"""Step 2 Multi-Modal Anomaly Detector: Prometheus Metrics + Loki LogQL Isolation Forest.

Combines 5 synchronized 60s features per real service ``(host, log_service)`` across
VM1 (``monitoring-vm1``), VM2 (``workload-vm2``), and EC2 (``cloud-workload``):
  f0: ``log_err_log1p``  = ln(1 + 2m avg error/fatal/5xx/auth-fail lines per minute)
  f1: ``log_err_ratio``  = 2m avg error lines / (1 + 2m avg total lines)
  f2: ``log_vol_log1p``  = ln(1 + 2m avg total log lines per minute)
  f3: ``host_cpu``       = host CPU usage ratio (0..1)
  f4: ``mem_or_latency`` = container working-set ratio, HTTP latency (s), or host memory ratio

Key mathematical safeguards:
1. **Anti-poisoning clean fit**: excludes ``test_window_ranges`` and ``incidents`` windows,
   and respects ``min_timestamp`` after service additions / topology changes.
2. **One-sided directional stress scaling**: normalizes each feature against its clean median
   and MAD scale (``max(1.4826 * MAD, sigma_floor)``) and rectifies ``max(0, z_j)`` so quiet
   night-time drops in CPU, RAM, or log rate are never flagged as anomalies.
3. **Non-saturating hybrid Isolation Forest score**: combines ``sklearn.ensemble.IsolationForest``
   tree-depth excess (capturing non-linear multi-modal co-occurrence inside the operating
   envelope) with subspace radial energy ``0.5 * ||z^+||_2`` so severe out-of-envelope error
   bursts continue scaling monotonically instead of saturating at tree depth 1.
4. **Modality attribution**: exposes separate ``log_subspace_zscore`` and ``metric_subspace_zscore``
   alongside ``multimodal_zscore`` and ``anomaly_score`` (0..1) for Dashboard 08 & ablation eval.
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
    min_train_samples: int = 45         # 45 minutes of clean 1m history
    smooth_window_s: float = 120.0      # 2m causal smoothing of log counts & metrics
    sigma_floors: tuple[float, ...] = DEFAULT_SIGMA_FLOORS
    z_threshold: float = 4.5            # firing threshold on calibrated multimodal_zscore
    min_err_lines_for_pure_log: float = 3.0  # pure log trigger requires >= 3 error lines/min
    for_duration_s: float = 60.0        # 1m persistence
    random_state: int = 42


@dataclass(frozen=True)
class MultimodalScore:
    ready: bool
    anomaly_score: float                # bounded [0, 1] severity index
    multimodal_zscore: float            # calibrated combined Isolation Forest + radial z-score
    log_subspace_zscore: float          # log-modality z-score (f0..f2)
    metric_subspace_zscore: float       # metric-modality z-score (f3..f4)
    err_lines_per_min: float            # smoothed 2m error log rate (lines/min)
    total_lines_per_min: float          # smoothed 2m total log rate (lines/min)


def _causal_moving_mean(ts: np.ndarray, X: np.ndarray, window_s: float) -> np.ndarray:
    """Compute causal trailing average over ``[t - window_s, t]`` for a 2D array ``(N, D)``."""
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

    f0 = np.log1p(err_2m)
    f1 = err_2m / (1.0 + tot_2m)
    f2 = np.log1p(tot_2m)
    X = np.column_stack([f0, f1, f2, cpu_2m, aux_2m])
    return X, err_2m, tot_2m


class MultimodalIsolationForest:
    """Per-service Multi-Modal Isolation Forest combining Prometheus metrics and Loki logs."""

    def __init__(self, config: MultimodalConfig | None = None):
        self.cfg = config or MultimodalConfig()
        self.ready: bool = False
        self._medians: np.ndarray | None = None
        self._sigmas: np.ndarray | None = None
        self._forest: IsolationForest | None = None
        self._raw_med: float = 0.45
        self._raw_mad: float = 0.03

    def _transform_stress(self, X: np.ndarray) -> np.ndarray:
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
        sigmas = np.maximum(mads, floors)

        self._medians = medians
        self._sigmas = sigmas
        Zc = self._transform_stress(Xc)

        # Tiny deterministic jitter prevents degenerate zero-variance splits on completely silent logs
        rng = np.random.default_rng(self.cfg.random_state)
        Zc_fit = Zc + rng.normal(0.0, 1e-4, size=Zc.shape)

        forest = IsolationForest(
            n_estimators=self.cfg.n_estimators,
            max_samples=min(self.cfg.max_samples, n_clean),
            contamination="auto",
            random_state=self.cfg.random_state,
            n_jobs=1,
        )
        forest.fit(Zc_fit)
        raw_clean = -forest.score_samples(Zc)
        raw_med = float(np.median(raw_clean))
        raw_mad = max(float(1.4826 * np.median(np.abs(raw_clean - raw_med))), 0.025)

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
        """Return ``(anomaly_scores, mm_zscores, log_zscores, metric_zscores, firing_bool)``."""
        ts = np.asarray(timestamps, dtype=np.float64)
        n = len(ts)
        if not self.ready or self._forest is None or n == 0:
            nan_arr = np.full(n, np.nan, dtype=np.float64)
            return nan_arr, nan_arr.copy(), nan_arr.copy(), nan_arr.copy(), np.zeros(n, dtype=bool)

        X, err_2m, _ = build_feature_matrix(
            ts, log_err, log_total, host_cpu, mem_or_lat, self.cfg.smooth_window_s
        )
        Z = self._transform_stress(X)
        raw_scores = -self._forest.score_samples(Z)
        tree_z = np.maximum(0.0, (raw_scores - self._raw_med) / self._raw_mad)

        log_z = np.sqrt(np.sum(Z[:, :3] ** 2, axis=1))
        metric_z = np.sqrt(np.sum(Z[:, 3:] ** 2, axis=1))
        radial_z = np.sqrt(np.sum(Z ** 2, axis=1))

        # Hybrid score: Isolation Forest non-linear co-occurrence + monotone radial excess
        mm_z = 0.55 * tree_z + 0.65 * radial_z
        anom_score = 1.0 - np.exp(-np.maximum(0.0, mm_z) / 6.0)

        # Require physical significance: either >= min_err_lines/min OR cross-modal joint stress
        meaningful = (
            (err_2m >= self.cfg.min_err_lines_for_pure_log)
            | ((log_z >= 1.8) & (metric_z >= 1.8))
            | (metric_z >= 4.0)
            | (Z[:, 2] >= 4.5)  # 4.5-sigma sudden log storm
        )
        cond = (mm_z > self.cfg.z_threshold) & meaningful & np.isfinite(mm_z)
        firing = apply_for_duration(ts, cond, self.cfg.for_duration_s)
        return anom_score, mm_z, log_z, metric_z, firing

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
        t_tail = ts[sl]
        X, err_2m, tot_2m = build_feature_matrix(
            t_tail,
            np.asarray(log_err, dtype=np.float64)[sl],
            np.asarray(log_total, dtype=np.float64)[sl],
            np.asarray(host_cpu, dtype=np.float64)[sl],
            np.asarray(mem_or_lat, dtype=np.float64)[sl],
            self.cfg.smooth_window_s,
        )
        z_last = self._transform_stress(X[-1:, :])[0]
        raw_last = float(-self._forest.score_samples(z_last.reshape(1, -1))[0])
        tree_z = max(0.0, (raw_last - self._raw_med) / self._raw_mad)
        log_z = float(np.sqrt(np.sum(z_last[:3] ** 2)))
        metric_z = float(np.sqrt(np.sum(z_last[3:] ** 2)))
        radial_z = float(np.sqrt(np.sum(z_last ** 2)))
        mm_z = 0.55 * tree_z + 0.65 * radial_z
        anom_score = 1.0 - math.exp(-max(0.0, mm_z) / 6.0)

        return MultimodalScore(
            ready=True,
            anomaly_score=anom_score,
            multimodal_zscore=mm_z,
            log_subspace_zscore=log_z,
            metric_subspace_zscore=metric_z,
            err_lines_per_min=float(err_2m[-1]),
            total_lines_per_min=float(tot_2m[-1]),
        )
