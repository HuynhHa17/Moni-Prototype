"""Robust resource exhaustion forecaster (Theil-Sen) and 24h seasonal baseline (Fourier + Huber).

1. ``TheilSenForecaster``:
   Computes the median of all pairwise slopes (29.3% breakdown point) on two windows
   (default 15m short + 3h long) with a lower-quantile monotonicity gate (``slope_p25 > 0``)
   so temporary write-then-delete bursts or GC spikes do not trigger false exhaustion alerts.

2. ``FourierSeasonalModel``:
   Models diurnal (24h) periodicity using K Fourier harmonics fitted via Ridge-regularized
   Huber IRLS + MAD scale. Gracefully degrades to a robust Huber local baseline when
   clean history is shorter than 18h, and captures full day/night cycles at 24-48h.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Sequence
import numpy as np

from models.baseline import apply_for_duration
from models.residual import huber_linear_fit

DAY_SECONDS = 86400.0


def theil_sen_fit(
    timestamps: np.ndarray,
    values: np.ndarray,
    max_points: int = 90,
    min_dt_s: float = 30.0,
) -> tuple[float, float, float, float]:
    """Vectorized Theil-Sen estimator returning ``(slope_p50, intercept_at_end, slope_p25, slope_p75)``.

    Subsamples evenly to at most ``max_points`` (<= 4005 pairs -> <1 ms in numpy).
    """
    ts = np.asarray(timestamps, dtype=np.float64)
    ys = np.asarray(values, dtype=np.float64)
    valid = np.isfinite(ts) & np.isfinite(ys)
    ts, ys = ts[valid], ys[valid]
    n = len(ts)
    if n < 4:
        return math.nan, math.nan, math.nan, math.nan

    if n > max_points:
        idx = np.linspace(0, n - 1, max_points, dtype=int)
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
    short_window_s: float = 900.0       # 15m: catches 15-60m ramps (disk-full-slow, container leak)
    long_window_s: float = 10800.0      # 3h: catches slow multi-hour creeps (TSDB, slow disk fill)
    min_short_points: int = 6
    min_long_points: int = 18
    floor_value: float = 0.25           # ignore empty disks/RAM below 25% when growing toward 1.0
    ceiling_value: float = 1e18         # for depleting metrics (CPU credits), only forecast below ceiling
    max_eta_s: float = 172800.0         # cap reported finite ETA at 48h (above = inf / safe)


@dataclass(frozen=True)
class ExhaustionForecast:
    ready: bool
    current_est: float
    slope_per_sec: float
    eta_seconds: float                  # math.inf when stable or moving away from limit
    window_used: str                    # "short", "long", or "none"


class TheilSenForecaster:
    """Dual-window robust Time-to-Exhaustion forecaster."""

    def __init__(self, config: TheilSenConfig | None = None):
        self.cfg = config or TheilSenConfig()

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

        # Short window evaluation (15m): requires stricter monotonicity (p25 > 0 for growth, p75 < 0 for drain).
        short_mask = ts >= now - self.cfg.short_window_s
        short_eta = math.inf
        short_slope = 0.0
        short_est = y_latest
        has_short = int(np.sum(short_mask)) >= self.cfg.min_short_points
        if has_short:
            s_p50, s_est, s_p25, s_p75 = theil_sen_fit(ts[short_mask], ys[short_mask])
            if math.isfinite(s_p50):
                short_slope, short_est = s_p50, s_est
                if growing and s_p25 > 1e-9 and s_p50 > 1e-9:
                    short_eta = max(0.0, (target - max(y_latest, s_est)) / s_p50)
                elif (not growing) and s_p75 < -1e-9 and s_p50 < -1e-9:
                    short_eta = max(0.0, (min(y_latest, s_est) - target) / (-s_p50))

        # Long window evaluation (3h): catches slow steady drift.
        long_mask = ts >= now - self.cfg.long_window_s
        long_eta = math.inf
        long_slope = 0.0
        long_est = y_latest
        if int(np.sum(long_mask)) >= self.cfg.min_long_points:
            l_p50, l_est, l_p25, l_p75 = theil_sen_fit(ts[long_mask], ys[long_mask])
            if math.isfinite(l_p50):
                long_slope, long_est = l_p50, l_est
                if growing and l_p25 > 1e-10 and l_p50 > 1e-10:
                    long_eta = max(0.0, (target - max(y_latest, l_est)) / l_p50)
                elif (not growing) and l_p75 < -1e-10 and l_p50 < -1e-10:
                    long_eta = max(0.0, (min(y_latest, l_est) - target) / (-l_p50))

        # Choose the active hazard: short monotonic trend takes precedence during acute leaks;
        # otherwise use long-window steady drift.
        if math.isfinite(short_eta) and short_eta <= self.cfg.max_eta_s:
            return ExhaustionForecast(True, short_est, short_slope, short_eta, "short")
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


@dataclass(frozen=True)
class FourierConfig:
    harmonics: int = 3
    min_train_samples: int = 120        # >= 2h at 1m step before model_ready = 1
    full_day_span_s: float = 64800.0    # >= 18h unlocks low-penalty diurnal harmonics
    short_avg_window_s: float = 300.0   # 5m smoothing of current signal (like avg5m in anomaly.yml)
    sigma_floor: float = 0.02           # 2 percentage points floor for CPU ratio
    z_threshold: float = 3.5
    min_delta: float = 0.15             # +15 percentage points above seasonal baseline
    for_duration_s: float = 300.0       # 5m (2x faster than ZScore6h's 10m with lower FP)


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
    ) -> bool:
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        if len(ts) != len(ys) or len(ts) < self.cfg.min_train_samples:
            self.ready = False
            return False

        valid = np.isfinite(ts) & np.isfinite(ys)
        if clean_mask is not None:
            valid = valid & np.asarray(clean_mask, dtype=bool)
        if int(np.sum(valid)) < self.cfg.min_train_samples:
            self.ready = False
            return False

        tv, yv = ts[valid], ys[valid]
        span = float(tv[-1] - tv[0])
        X = _fourier_design(tv, self.cfg.harmonics)
        # When history covers < 18h, shrink harmonic coefficients strongly toward 0 so the
        # baseline behaves as a robust Huber constant without extrapolating wild sine waves.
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
