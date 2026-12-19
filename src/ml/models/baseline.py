"""Reference baselines matching current PromQL rules (anomaly.yml & predict_linear).

Used by ``src/ml/eval/`` as Mốc 0 (control baseline):
- ``ZScore6hDetector``: reproduces ``CpuUsageAnomaly`` in ``prometheus/rules/anomaly.yml``:
  5m rolling mean vs 6h baseline (offset 10m), stddev clamped at 0.02, requires >= 3h
  baseline samples, fires when z > 3 and (avg5m - mean6h) > min_delta continuously for 10m.
- ``OlsPredictLinear``: reproduces PromQL ``predict_linear(v[window], horizon)`` via
  ordinary least squares, plus projected time-to-exhaustion (ETA in seconds).
"""

from __future__ import annotations

from dataclasses import dataclass
import math
import numpy as np


@dataclass(frozen=True)
class ZScore6hConfig:
    short_window_s: float = 300.0        # 5m
    baseline_window_s: float = 21600.0   # 6h
    offset_s: float = 600.0              # 10m offset before current instant
    min_samples: int = 180               # >= 3h at 1m step (or 720 at 15s step)
    stddev_floor: float = 0.02           # clamp_min(stddev6h, 0.02)
    z_threshold: float = 3.0
    min_delta: float = 0.15
    for_duration_s: float = 600.0        # for: 10m


class ZScore6hDetector:
    """Exact offline/online reproduction of PromQL ``CpuUsageAnomaly`` (anomaly.yml)."""

    def __init__(self, config: ZScore6hConfig | None = None):
        self.cfg = config or ZScore6hConfig()

    def score_series(self, timestamps: np.ndarray, values: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        """Return (zscores, firing_bool) evaluated causally at every timestamp."""
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        n = len(ts)
        zscores = np.full(n, np.nan, dtype=np.float64)
        cond = np.zeros(n, dtype=bool)
        if n == 0:
            return zscores, cond

        # Infer adaptive min_samples when sample spacing differs from 60s (e.g. 15s or 300s NAB CSVs):
        # anomaly.yml requires >= 50% of the 6h window (3h of data).
        if n >= 2:
            dt = float(np.median(np.diff(ts)))
            min_pts = max(6, int(round(0.5 * self.cfg.baseline_window_s / max(dt, 1.0))))
        else:
            min_pts = self.cfg.min_samples

        short_lo = np.searchsorted(ts, ts - self.cfg.short_window_s, side="left")
        base_hi = np.searchsorted(ts, ts - self.cfg.offset_s, side="right")
        base_lo = np.searchsorted(ts, ts - self.cfg.offset_s - self.cfg.baseline_window_s, side="left")

        for i in range(n):
            b0, b1 = int(base_lo[i]), int(base_hi[i])
            if b1 - b0 < min_pts:
                continue
            s0 = int(short_lo[i])
            short_slice = ys[s0 : i + 1]
            base_slice = ys[b0:b1]
            valid_short = short_slice[np.isfinite(short_slice)]
            valid_base = base_slice[np.isfinite(base_slice)]
            if len(valid_short) == 0 or len(valid_base) < min_pts:
                continue
            avg5m = float(np.mean(valid_short))
            mean6h = float(np.mean(valid_base))
            std6h = max(float(np.std(valid_base, ddof=0)), self.cfg.stddev_floor)
            z = (avg5m - mean6h) / std6h
            zscores[i] = z
            if z > self.cfg.z_threshold and (avg5m - mean6h) > self.cfg.min_delta:
                cond[i] = True

        firing = apply_for_duration(ts, cond, self.cfg.for_duration_s)
        return zscores, firing


def apply_for_duration(timestamps: np.ndarray, condition: np.ndarray, for_s: float) -> np.ndarray:
    """Prometheus ``for:`` semantics: true only after condition holds continuously for ``for_s``."""
    ts = np.asarray(timestamps, dtype=np.float64)
    cond = np.asarray(condition, dtype=bool)
    n = len(ts)
    out = np.zeros(n, dtype=bool)
    if for_s <= 0:
        return cond.copy()
    active_since: float | None = None
    for i in range(n):
        if not cond[i]:
            active_since = None
            continue
        if active_since is None:
            active_since = float(ts[i])
        if float(ts[i]) - active_since >= for_s - 1e-9:
            out[i] = True
    return out


class OlsPredictLinear:
    """Exact reproduction of PromQL ``predict_linear(v[window_s], horizon_s)`` and OLS ETA."""

    def __init__(self, window_s: float = 3600.0, floor_value: float = 0.0):
        self.window_s = float(window_s)
        self.floor_value = float(floor_value)

    def predict_at(
        self,
        timestamps: np.ndarray,
        values: np.ndarray,
        eval_time: float | None = None,
        target: float = 1.0,
    ) -> tuple[float, float]:
        """Return (slope_per_sec, eta_seconds_to_target).

        Returns ``(nan, inf)`` when fewer than 2 valid samples exist in the window,
        and ``eta = inf`` when current value is below ``floor_value`` or slope does not
        move toward ``target``.
        """
        ts = np.asarray(timestamps, dtype=np.float64)
        ys = np.asarray(values, dtype=np.float64)
        if len(ts) < 2:
            return math.nan, math.inf
        now = float(ts[-1] if eval_time is None else eval_time)
        mask = (ts >= now - self.window_s) & (ts <= now) & np.isfinite(ys)
        tw = ts[mask]
        yw = ys[mask]
        if len(tw) < 2:
            return math.nan, math.inf

        # PromQL linearRegression: center time around now for numerical stability.
        dt = tw - now
        dt_mean = float(np.mean(dt))
        y_mean = float(np.mean(yw))
        denom = float(np.sum((dt - dt_mean) ** 2))
        if denom <= 1e-12:
            return 0.0, math.inf
        cov = float(np.sum((dt - dt_mean) * (yw - y_mean)))
        slope = cov / denom
        intercept_now = y_mean - slope * dt_mean

        if target >= intercept_now:
            if intercept_now < self.floor_value or slope <= 1e-12:
                return slope, math.inf
            return slope, max(0.0, (target - intercept_now) / slope)
        # Depleting resource (e.g. EC2 CPU credits draining toward 0)
        if slope >= -1e-12:
            return slope, math.inf
        return slope, max(0.0, (target - intercept_now) / slope)
