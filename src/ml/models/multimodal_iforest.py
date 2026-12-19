"""Pure Standard Multi-Modal Isolation Forest (Prometheus Metrics + Loki LogQL).

Uses ``sklearn.ensemble.IsolationForest`` (Liu, Ting & Zhou, ICDM 2008) directly on a
5-dimensional per-service feature vector synchronized at 60-second resolution across all
real hosts (``monitoring-vm1``, ``workload-vm2``, ``cloud-workload``):
  x0: ``log_err_log1p``  = ln(1 + 2m avg error/fatal/5xx/auth-fail lines per minute)
  x1: ``log_err_ratio``  = 2m avg error lines / (1 + 2m avg total lines)
  x2: ``log_vol_log1p``  = ln(1 + 2m avg total log lines per minute)
  x3: ``host_cpu``       = 2m host CPU usage ratio (0..1)
  x4: ``mem_or_latency`` = container working-set ratio, HTTP probe latency (s), or host RAM ratio

Design principles (no hand-crafted hybrid score mixing):
1. **Clean anti-poisoning fit**: excludes ``test_window_ranges`` and ``incidents`` windows from
   PostgreSQL and respects ``min_timestamp`` after service deployments / topology updates.
2. **One-sided robust preprocessing**: scales each feature by its clean median and MAD scale
   ``z_j = max(0, (x_j - med_j) / max(1.4826 * MAD_j, floor_j))`` so off-peak drops in CPU or
   log traffic sit at the origin ``0`` instead of looking like two-tailed outliers.
3. **100% pure Isolation Forest anomaly score**:
   - ``iforest_score`` is literally ``-forest.score_samples(Z)`` in ``(0, 1]`` (the exact
     Liu-Ting-Zhou isolation score ``2 ** (-E(h(x)) / c(n))`` — no blended radial heuristics).
   - ``iforest_zscore`` standardizes ``iforest_score`` against the training distribution's own
     clean median & MAD ``max(0, (s - med_clean) / mad_clean)`` so one threshold generalizes
     across quiet and busy services alike.
4. **Explainability breakdown**: exports ``log_feature_zscore`` and ``metric_feature_zscore``
   purely for operator attribution on Dashboard 08 (never added into the Isolation Forest score).
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Sequence
import numpy as np
from sklearn.ensemble import IsolationForest

from models.baseline import apply_for_duration

FEATURE_NAMES: tuple[str, ...] = (
    "log_err_log1p",
    "log_err_ratio",
    "log_vol_log1p",
    "host_cpu",
    "mem_or_latency",
)
DEFAULT_SIGMA_FLOORS: tuple[float, ...] = (0.28, 0.06, 0.40, 0.03, 0.03)


@dataclass(frozen=True)
class MultimodalConfig:
    n_estimators: int = 100
    max_samples: int = 256
    min_train_samples: int = 45         # >= 45 minutes of clean 1m history
    smooth_window_s: float = 120.0      # 2m causal trailing mean
    sigma_floors: tuple[float, ...] = DEFAULT_SIGMA_FLOORS
    score_threshold: float = 0.58       # minimum Liu-Ting-Zhou isolation score 2^(-E(h)/c(n))
    z_threshold: float = 4.0            # minimum standardized isolation excess over clean baseline
    for_duration_s: float = 60.0        # 1m persistence
    random_state: int = 42


@dataclass(frozen=True)
class MultimodalScore:
    ready: bool
    iforest_score: float                # pure Liu-Ting-Zhou Isolation Forest score in (0, 1]
    iforest_zscore: float               # standardized excess of iforest_score over clean baseline
    log_feature_zscore: float           # explainability only: L2 norm of standardized log features
    metric_feature_zscore: float        # explainability only: L2 norm of standardized metric features
    err_lines_per_min: float            # 2m smoothed Loki error lines/min
    total_lines_per_min: float          # 2m smoothed Loki total lines/min


def _causal_moving_mean(ts: np.ndarray, X: np.ndarray, window_s: float) -> np.ndarray:
    """Causal trailing average over ``[t - window_s, t]`` for a 2D array ``(N, D)``."""
    n = len(ts)
    if n == 0 or window_s <= 0.0:
        return X.copy()
    lo_idx = np.searchsorted(ts, ts - window_s, side="left")
    out = np.empty_like(X, dtype=np.float64)
    csum = np.vstack([np.zeros((1, X.shape[1]), dtype=np.float64), np.cumsum(X, axis=0)])
    counts = (np.arange(n) + 1 - lo_idx).reshape(-1, 1)
    out[:] = (csum[np.arange(n) + 1] - csum[lo_idx]) / np.maximum(counts, 1)
    return out


def build_feature_matrix(
    timestamps: Sequence[float],
    log_err: Sequence[float],
    log_total: Sequence[float],
    host_cpu: Sequence[float],
    mem_or_lat: Sequence[float],
    smooth_window_s: float = 120.0,
) -> tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Build causal 5-D feature matrix ``X`` plus smoothed ``(err_2m, total_2m)``."""
    ts = np.asarray(timestamps, dtype=np.float64)
    raw = np.column_stack([
        np.maximum(0.0, np.asarray(log_err, dtype=np.float64)),
        np.maximum(0.0, np.asarray(log_total, dtype=np.float64)),
        np.maximum(0.0, np.asarray(host_cpu, dtype=np.float64)),
        np.maximum(0.0, np.asarray(mem_or_lat, dtype=np.float64)),
    ])
    sm = _causal_moving_mean(ts, raw, smooth_window_s)
    err_2m = sm[:, 0]
    tot_2m = sm[:, 1]
    cpu_2m = sm[:, 2]
    aux_2m = sm[:, 3]

    X = np.column_stack([
        np.log1p(err_2m),
        err_2m / (1.0 + tot_2m),
        np.log1p(tot_2m),
        cpu_2m,
        aux_2m,
    ])
    return X, err_2m, tot_2m


class MultimodalIsolationForest:
    """Standard Isolation Forest over synchronized Prometheus metric + Loki log features."""

    def __init__(self, config: MultimodalConfig | None = None, active_cols: Sequence[int] | None = None):
        self.cfg = config or MultimodalConfig()
        self.active_cols: tuple[int, ...] = tuple(range(5) if active_cols is None else active_cols)
        self.ready: bool = False
        self._medians: np.ndarray | None = None
        self._sigmas: np.ndarray | None = None
        self._forest: IsolationForest | None = None
        self._raw_med: float = 0.45
        self._raw_mad: float = 0.03

    def _preprocess(self, X: np.ndarray) -> np.ndarray:
        assert self._medians is not None and self._sigmas is not None
        z = (X - self._medians) / self._sigmas
        return np.clip(np.maximum(0.0, z), 0.0, 25.0)

    def fit(
        self,
        timestamps: Sequence[float],
        log_err: Sequence[float],
        log_total: Sequence[float],
        host_cpu: Sequence[float],
        mem_or_lat: Sequence[float],
        clean_mask: Sequence[bool] | None = None,
        min_timestamp: float = 0.0,
    ) -> bool:
        ts = np.asarray(timestamps, dtype=np.float64)
        if len(ts) < self.cfg.min_train_samples:
            self.ready = False
            return False

        X, _, _ = build_feature_matrix(
            ts, log_err, log_total, host_cpu, mem_or_lat, self.cfg.smooth_window_s
        )
        valid = np.all(np.isfinite(X), axis=1) & np.isfinite(ts) & (ts >= float(min_timestamp))
        if clean_mask is not None:
            valid = valid & np.asarray(clean_mask, dtype=bool)

        n_clean = int(np.sum(valid))
        if n_clean < self.cfg.min_train_samples:
            self.ready = False
            return False

        Xc = X[valid]
        medians = np.median(Xc, axis=0)
        mads = 1.4826 * np.median(np.abs(Xc - medians), axis=0)
        floors = np.asarray(self.cfg.sigma_floors, dtype=np.float64)
        self._medians = medians
        self._sigmas = np.maximum(mads, floors)

        Zc = self._preprocess(Xc)[:, self.active_cols]
        # Small deterministic dither prevents degenerate constant-column splits when clean error rate == 0
        rng = np.random.default_rng(self.cfg.random_state)
        Zc_fit = Zc + rng.normal(0.0, 1e-3, size=Zc.shape)

        forest = IsolationForest(
            n_estimators=self.cfg.n_estimators,
            max_samples=min(self.cfg.max_samples, n_clean),
            contamination="auto",
            random_state=self.cfg.random_state,
            n_jobs=1,
        )
        forest.fit(Zc_fit)

        # Pure Liu-Ting-Zhou isolation score s(x) = -score_samples(x) in (0, 1]
        raw_clean = -forest.score_samples(Zc)
        raw_med = float(np.median(raw_clean))
        p97_gap = float(np.quantile(raw_clean, 0.97) - raw_med)
        p995_gap = float(np.quantile(raw_clean, 0.995) - raw_med)
        raw_mad = max(
            float(1.4826 * np.median(np.abs(raw_clean - raw_med))),
            p97_gap / 2.6,
            p995_gap / 3.85,
            0.025,
        )

        self._forest = forest
        self._raw_med = raw_med
        self._raw_mad = raw_mad
        self.ready = True
        return True

    def score_series(
        self,
        timestamps: Sequence[float],
        log_err: Sequence[float],
        log_total: Sequence[float],
        host_cpu: Sequence[float],
        mem_or_lat: Sequence[float],
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Return ``(iforest_scores, iforest_zscores, log_z, metric_z, firing_bool)``."""
        ts = np.asarray(timestamps, dtype=np.float64)
        n = len(ts)
        if not self.ready or self._forest is None or n == 0:
            nan_arr = np.full(n, np.nan, dtype=np.float64)
            return nan_arr, nan_arr.copy(), nan_arr.copy(), nan_arr.copy(), np.zeros(n, dtype=bool)

        X, _, _ = build_feature_matrix(
            ts, log_err, log_total, host_cpu, mem_or_lat, self.cfg.smooth_window_s
        )
        Z_full = self._preprocess(X)
        Z_act = Z_full[:, self.active_cols]

        iforest_scores = -self._forest.score_samples(Z_act)
        iforest_z = np.maximum(0.0, (iforest_scores - self._raw_med) / self._raw_mad)

        # Explainability norms (never blended into iforest_scores or iforest_z!)
        log_z = np.sqrt(np.sum(Z_full[:, :3] ** 2, axis=1))
        metric_z = np.sqrt(np.sum(Z_full[:, 3:] ** 2, axis=1))

        cond = (
            (iforest_scores >= self.cfg.score_threshold)
            & (iforest_z > self.cfg.z_threshold)
            & np.isfinite(iforest_scores)
        )
        firing = apply_for_duration(ts, cond, self.cfg.for_duration_s)
        return iforest_scores, iforest_z, log_z, metric_z, firing

    def score_latest(
        self,
        timestamps: Sequence[float],
        log_err: Sequence[float],
        log_total: Sequence[float],
        host_cpu: Sequence[float],
        mem_or_lat: Sequence[float],
    ) -> MultimodalScore:
        if not self.ready or self._forest is None or len(timestamps) == 0:
            return MultimodalScore(False, math.nan, math.nan, math.nan, math.nan, math.nan, math.nan)

        ts = np.asarray(timestamps, dtype=np.float64)
        tail_n = min(len(ts), 10)
        sl = slice(len(ts) - tail_n, len(ts))
        X, err_2m, tot_2m = build_feature_matrix(
            ts[sl],
            np.asarray(log_err, dtype=np.float64)[sl],
            np.asarray(log_total, dtype=np.float64)[sl],
            np.asarray(host_cpu, dtype=np.float64)[sl],
            np.asarray(mem_or_lat, dtype=np.float64)[sl],
            self.cfg.smooth_window_s,
        )
        z_last = self._preprocess(X[-1:, :])[0]
        z_act = z_last[list(self.active_cols)].reshape(1, -1)

        if_score = float(-self._forest.score_samples(z_act)[0])
        if_z = max(0.0, (if_score - self._raw_med) / self._raw_mad)
        log_z = float(np.sqrt(np.sum(z_last[:3] ** 2)))
        metric_z = float(np.sqrt(np.sum(z_last[3:] ** 2)))

        return MultimodalScore(
            ready=True,
            iforest_score=if_score,
            iforest_zscore=if_z,
            log_feature_zscore=log_z,
            metric_feature_zscore=metric_z,
            err_lines_per_min=float(err_2m[-1]),
            total_lines_per_min=float(tot_2m[-1]),
        )
