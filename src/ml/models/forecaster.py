"""Robust resource exhaustion forecaster (Theil-Sen) and 24h seasonal baseline (Fourier + Huber).

1. ``TheilSenForecaster``:
   - Computes the median of all pairwise slopes (29.3% breakdown point) on two windows
     (15m short + 3h long) with a lower-quantile monotonicity gate (``slope_p25 > 0``).
   - **Step-change immunity**: verifies the most recent tail sub-window (last 5m for 15m,
     last 45m for 3h) is *still actively moving toward exhaustion* (``tail_p50 >= 0.25 * p50``).
     A one-time step jump from deploying a new service / ``docker pull`` / DB allocation that
     subsequently flattens out will NOT trigger a false exhaustion alert.

2. ``FourierSeasonalModel``:
   - Models diurnal (24h) periodicity using K Fourier harmonics fitted via Ridge-regularized
     Huber IRLS + MAD scale.
   - Requires at least ``min_span_s`` (default 20h) of clean clock span before unlocking
     diurnal anomaly alerts so day-1 night-to-morning transitions never false-alarm, and
     supports ``baseline_reset_at`` when new services are added on a host.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Sequence
import numpy as np

from models.baseline import OlsPredictLinear, apply_for_duration
from models.residual import huber_linear_fit

DAY_SECONDS = 86400.0


def theil_sen_fit(
    timestamps: np.ndarray,
    values: np.ndarray,
    max_points: int = 90,
    min_dt_s: float = 30.0,
) -> tuple[float, float, float, float]:
    """Vectorized Theil-Sen estimator returning ``(slope_p50, intercept_at_end, slope_p25, slope_p75)``.

    Subsamples evenly across *time* (rather than raw array index) up to ``max_points``.
    """
    ts = np.asarray(timestamps, dtype=np.float64)
    ys = np.asarray(values, dtype=np.float64)
    valid = np.isfinite(ts) & np.isfinite(ys)
    ts, ys = ts[valid], ys[valid]
    n = len(ts)
    if n < 4:
        return math.nan, math.nan, math.nan, math.nan

    order = np.argsort(ts)
    ts, ys = ts[order], ys[order]

    if n > max_points and ts[-1] > ts[0]:
        target_grid = np.linspace(ts[0], ts[-1], max_points)
        idx = np.unique(np.searchsorted(ts, target_grid, side="left"))
        idx = idx[idx < n]
        if len(idx) >= 4:
            ts, ys = ts[idx], ys[idx]
            n = len(ts)

    t_end = float(ts[-1])
    dt_rel = ts - t_end
    i_idx, j_idx = np.triu_indices(n, k=1)
    dts = dt_rel[j_idx] - dt_rel[i_idx]
    keep = dts >= min_dt_s
    if not np.any(keep):
        return 0.0, float(np.median(ys)), 0.0, 0.0

    slopes = (ys[j_idx[keep]] - ys[i_idx[keep]]) / dts[keep]
    p25, p50, p75 = np.quantile(slopes, [0.25, 0.50, 0.75])
    slope = float(p50)
    intercept_end = float(np.median(ys - slope * dt_rel))
    return slope, intercept_end, float(p25), float(p75)


@dataclass(frozen=True)
class TheilSenConfig:
    fast_window_s: float = 360.0        # 6m: locks onto active ramps in 4m while rejecting 1-2m bursts
    short_window_s: float = 900.0       # 15m: catches 15-60m ramps (disk-full-slow, container leak)
    long_window_s: float = 10800.0      # 3h: catches slow multi-hour creeps (TSDB, slow disk fill)
    min_fast_points: int = 6
    min_short_points: int = 6
    min_long_points: int = 18
    floor_value: float = 0.25           # ignore empty disks/RAM below 25% when growing toward 1.0
    ceiling_value: float = 1e18         # for depleting metrics (CPU credits), only forecast below ceiling
    max_eta_s: float = 172800.0         # cap reported finite ETA at 48h (above = inf / safe)
    tail_continuation_ratio: float = 0.25  # recent tail must keep >= 25% of window slope (blocks step-ups)


@dataclass(frozen=True)
class ExhaustionForecast:
    ready: bool
    current_est: float
    slope_per_sec: float
    eta_seconds: float                  # math.inf when stable, stepped-then-flat, or moving away
    window_used: str                    # "short", "long", or "none"


class TheilSenForecaster:
    """Dual-window robust Time-to-Exhaustion forecaster with step-change immunity."""

    def __init__(self, config: TheilSenConfig | None = None):
        self.cfg = config or TheilSenConfig()

    def _window_eta(
        self,
        ts: np.ndarray,
        ys: np.ndarray,
        now: float,
        window_s: float,
        min_pts: int,
        target: float,
        growing: bool,
        min_slope: float,
    ) -> tuple[float, float, float]:
        """Evaluate one window + recent tail continuation check. Returns ``(eta, slope, est)``."""
        y_latest = float(ys[-1])
        w_mask = ts >= now - window_s
        if int(np.sum(w_mask)) < min_pts:
            return math.inf, 0.0, y_latest

        tw, yw = ts[w_mask], ys[w_mask]
        p50, est, p25, p75 = theil_sen_fit(tw, yw)
        if not math.isfinite(p50):
            return math.inf, 0.0, y_latest

        # Check recent tail (last 1/3 of window, at least 180s) to block one-time step changes
        # such as `docker pull` or initial service memory allocation that already flattened out.
        tail_span = max(180.0, window_s / 3.0)
        t_mask = tw >= now - tail_span
        tail_ok = True
        if int(np.sum(t_mask)) >= 4 and self.cfg.tail_continuation_ratio > 0.0:
            tp50, _, _, _ = theil_sen_fit(tw[t_mask], yw[t_mask])
            if math.isfinite(tp50):
                if growing:
                    tail_ok = tp50 >= self.cfg.tail_continuation_ratio * p50
                else:
                    tail_ok = tp50 <= self.cfg.tail_continuation_ratio * p50

        if growing:
            if p25 > min_slope and p50 > min_slope and tail_ok:
                return max(0.0, (target - max(y_latest, est)) / p50), p50, est
        else:
            if p75 < -min_slope and p50 < -min_slope and tail_ok:
                return max(0.0, (min(y_latest, est) - target) / (-p50)), p50, est

        return math.inf, p50, est

    def predict_at(
        self,
        timestamps: Sequence[float],
        values: Sequence[float],
        eval_time: float | None = None,
        target: float = 1.0,
    ) -> ExhaustionForecast:
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        valid = np.isfinite(ts) & np.isfinite(ys)
        ts, ys = ts[valid], ys[valid]
        if len(ts) < self.cfg.min_short_points:
            return ExhaustionForecast(False, math.nan, math.nan, math.inf, "none")

        now = float(ts[-1] if eval_time is None else eval_time)
        mask_now = ts <= now
        ts, ys = ts[mask_now], ys[mask_now]
        if len(ts) < self.cfg.min_short_points:
            return ExhaustionForecast(False, math.nan, math.nan, math.inf, "none")

        y_latest = float(ys[-1])
        growing = target >= y_latest

        # Gate 1: activity floor/ceiling so near-empty resources do not emit noisy ETAs.
        if growing and y_latest < self.cfg.floor_value:
            return ExhaustionForecast(True, y_latest, 0.0, math.inf, "none")
        if (not growing) and y_latest > self.cfg.ceiling_value:
            return ExhaustionForecast(True, y_latest, 0.0, math.inf, "none")

        fast_eta, fast_slope, fast_est = self._window_eta(
            ts, ys, now, self.cfg.fast_window_s, self.cfg.min_fast_points, target, growing, 5e-5
        )
        # Fast 6m window requires sustained consecutive step consistency (>= len-2 steps moving toward target)
        # so 1-2 minute noisy bursts can never trigger a fast-window false alarm.
        f_mask = ts >= now - self.cfg.fast_window_s
        if int(np.sum(f_mask)) >= self.cfg.min_fast_points:
            diffs = np.diff(ys[f_mask])
            consistent_steps = int(np.sum(diffs > 0.0)) if growing else int(np.sum(diffs < 0.0))
            if consistent_steps < max(4, len(diffs) - 1):
                fast_eta = math.inf
        short_eta, short_slope, short_est = self._window_eta(
            ts, ys, now, self.cfg.short_window_s, self.cfg.min_short_points, target, growing, 1e-9
        )
        long_eta, long_slope, long_est = self._window_eta(
            ts, ys, now, self.cfg.long_window_s, self.cfg.min_long_points, target, growing, 1e-10
        )

        if math.isfinite(short_eta) and short_eta <= self.cfg.max_eta_s:
            return ExhaustionForecast(True, short_est, short_slope, short_eta, "short")
        if math.isfinite(fast_eta) and fast_eta <= self.cfg.max_eta_s:
            return ExhaustionForecast(True, fast_est, fast_slope, fast_eta, "fast")
        if math.isfinite(long_eta) and long_eta <= self.cfg.max_eta_s:
            return ExhaustionForecast(True, long_est, long_slope, long_eta, "long")
        return ExhaustionForecast(True, short_est, short_slope, math.inf, "none")


def _fourier_design(timestamps: np.ndarray, order: int) -> np.ndarray:
    cols = [np.ones(len(timestamps), dtype=np.float64)]
    omega = 2.0 * math.pi / DAY_SECONDS
    for k in range(1, order + 1):
        angle = k * omega * timestamps
        cols.append(np.sin(angle))
        cols.append(np.cos(angle))
    return np.column_stack(cols)


class OlsExhaustionForecaster:
    """ML-06: time-to-exhaustion by ordinary least squares over 15 minutes, i.e. PromQL
    ``predict_linear(v[15m], ...)``, plus a tail check against one-off steps.

    Walk-forward Moni-NAB on the lab (19/12): Step 2 with this forecaster 75.0, with Theil-Sen
    54.6. The tail check: the last ``tail_s`` must still move toward the target at no less than
    ``tail_ratio`` of the 15-minute slope, else a jump that already flattened (``docker pull``,
    a service's first allocation) is not called a fill.
    """

    def __init__(self, floor_value: float = 0.0, window_s: float = 900.0, tail_s: float = 300.0,
                 min_points: int = 6, tail_ratio: float = 0.2):
        self.floor_value = float(floor_value)
        self.window_s = float(window_s)
        self.tail_s = float(tail_s)
        self.min_points = int(min_points)
        self.tail_ratio = float(tail_ratio)
        self._full = OlsPredictLinear(window_s=self.window_s, floor_value=self.floor_value)
        self._tail = OlsPredictLinear(window_s=self.tail_s, floor_value=-math.inf)

    def predict_at(self, timestamps: Sequence[float], values: Sequence[float], target: float = 1.0) -> ExhaustionForecast:
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        if len(ts) == 0:
            return ExhaustionForecast(False, math.nan, 0.0, math.inf, "none")
        now = float(ts[-1])
        latest = float(ys[-1])
        if int(np.sum((ts >= now - self.window_s) & np.isfinite(ys))) < self.min_points:
            return ExhaustionForecast(False, latest, 0.0, math.inf, "none")
        slope, eta = self._full.predict_at(ts, ys, target=target)
        if not math.isfinite(slope):
            slope = 0.0
        if math.isfinite(eta):
            tail_slope, _ = self._tail.predict_at(ts, ys, target=target)
            toward = slope if target >= latest else -slope
            tail_toward = (tail_slope if target >= latest else -tail_slope) if math.isfinite(tail_slope) else 0.0
            if tail_toward < self.tail_ratio * toward:
                eta = math.inf
        return ExhaustionForecast(True, latest, slope, eta, "ols15m")


def make_exhaustion_forecaster(floor_value: float):
    """RAM, disk and container forecasters: OLS 15m unless MONI_ML_FORECASTER=theil_sen."""
    import os
    if os.environ.get("MONI_ML_FORECASTER", "ols").strip().lower() == "theil_sen":
        return TheilSenForecaster(TheilSenConfig(floor_value=floor_value))
    return OlsExhaustionForecaster(floor_value=floor_value)


@dataclass(frozen=True)
class FourierConfig:
    harmonics: int = 3
    min_train_samples: int = 360        # >= 6h of clean points at 1m resolution
    min_ready_span_s: float = 64800.0   # >= 18h clock span required so day/night cycle is seen!
    full_day_span_s: float = 64800.0    # >= 18h unlocks low-penalty diurnal harmonics
    short_avg_window_s: float = 300.0   # 5m smoothing of current signal (like avg5m in anomaly.yml)
    sigma_floor: float = 0.02           # 2 percentage points floor for CPU ratio
    z_threshold: float = 3.5
    min_delta: float = 0.15             # +15 percentage points above seasonal baseline
    for_duration_s: float = 300.0       # 5m


@dataclass(frozen=True)
class SeasonalScore:
    ready: bool
    expected: float
    upper_band: float
    zscore: float


class FourierSeasonalModel:
    """24-hour Fourier harmonic baseline fitted with Ridge-regularized Huber IRLS."""

    def __init__(self, config: FourierConfig | None = None):
        self.cfg = config or FourierConfig()
        self.ready: bool = False
        self.weights: np.ndarray | None = None
        self.sigma: float = self.cfg.sigma_floor

    def fit(
        self,
        timestamps: Sequence[float],
        values: Sequence[float],
        clean_mask: Sequence[bool] | None = None,
        min_timestamp: float = 0.0,
    ) -> bool:
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        if len(ts) != len(ys) or len(ts) < self.cfg.min_train_samples:
            self.ready = False
            return False

        valid = np.isfinite(ts) & np.isfinite(ys) & (ts >= float(min_timestamp))
        if clean_mask is not None:
            valid = valid & np.asarray(clean_mask, dtype=bool)
        if int(np.sum(valid)) < self.cfg.min_train_samples:
            self.ready = False
            return False

        tv, yv = ts[valid], ys[valid]
        span = float(tv[-1] - tv[0])
        if span < self.cfg.min_ready_span_s:
            # Not enough diurnal span yet (e.g. booted at 4 AM or host baseline just reset after
            # adding a new service): stay in cold-start (ready=False) instead of false-alarming.
            self.ready = False
            return False

        X = _fourier_design(tv, self.cfg.harmonics)
        harm_penalty = 0.05 if span >= self.cfg.full_day_span_s else 50.0 * len(tv)
        penalties = np.array([0.0] + [harm_penalty] * (2 * self.cfg.harmonics))

        w, mad_sigma = huber_linear_fit(X, yv, ridge_penalties=penalties)
        self.weights = w
        self.sigma = max(mad_sigma, self.cfg.sigma_floor)
        self.ready = True
        return True

    def expected_at(self, timestamps: np.ndarray) -> np.ndarray:
        ts = np.asarray(timestamps, dtype=np.float64)
        if not self.ready or self.weights is None or len(ts) == 0:
            return np.full(len(ts), np.nan, dtype=np.float64)
        return _fourier_design(ts, self.cfg.harmonics) @ self.weights

    def score_series(
        self,
        timestamps: Sequence[float],
        values: Sequence[float],
    ) -> tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
        """Return ``(expected, upper_band, zscores, firing_bool)`` causally smoothed over 5m."""
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        n = len(ts)
        if not self.ready or self.weights is None or n == 0:
            nan_arr = np.full(n, np.nan, dtype=np.float64)
            return nan_arr, nan_arr.copy(), nan_arr.copy(), np.zeros(n, dtype=bool)

        expected = self.expected_at(ts)
        band_half = max(self.cfg.z_threshold * self.sigma, self.cfg.min_delta)
        upper_band = expected + band_half

        short_lo = np.searchsorted(ts, ts - self.cfg.short_avg_window_s, side="left")
        avg_short = np.empty(n, dtype=np.float64)
        for i in range(n):
            sl = ys[int(short_lo[i]) : i + 1]
            v = sl[np.isfinite(sl)]
            avg_short[i] = float(np.mean(v)) if len(v) else math.nan

        diff = avg_short - expected
        zscores = diff / self.sigma
        cond = (zscores > self.cfg.z_threshold) & (diff > self.cfg.min_delta) & np.isfinite(avg_short)
        firing = apply_for_duration(ts, cond, self.cfg.for_duration_s)
        return expected, upper_band, zscores, firing

    def score_latest(self, timestamps: Sequence[float], values: Sequence[float]) -> SeasonalScore:
        if not self.ready or len(timestamps) == 0:
            return SeasonalScore(False, math.nan, math.nan, math.nan)
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        now = float(ts[-1])
        sl = ys[(ts >= now - self.cfg.short_avg_window_s) & np.isfinite(ys)]
        if len(sl) == 0:
            return SeasonalScore(False, math.nan, math.nan, math.nan)
        exp_now = float(self.expected_at(np.array([now]))[0])
        band_half = max(self.cfg.z_threshold * self.sigma, self.cfg.min_delta)
        avg_now = float(np.mean(sl))
        z = (avg_now - exp_now) / self.sigma
        return SeasonalScore(True, exp_now, exp_now + band_half, z)
