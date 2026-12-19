"""Resource exhaustion ETA forecast evaluator: Theil-Sen vs PromQL ``predict_linear`` (OLS).

Measures two key properties on gradual exhaustion trials (e.g. ``disk-full-slow``) and
burst-noise trials (temporary cache file write followed by deletion):
1. **ETA Accuracy** during true ramps toward threshold ``target`` (crossing at ``t_cross``):
   - Mean Absolute Error (``mae_s``) and Median Absolute Error (``medae_s``) in seconds
     between predicted ``eta_seconds(t)`` and true remaining time ``t_cross - t``.
   - Coverage rate (fraction of evaluation checkpoints before ``t_cross`` with a valid finite ETA).
2. **Burst Immunity** during non-exhausting temporary write bursts:
   - Number of false alarms where predicted ``eta_seconds <= alert_horizon_s`` despite the
     resource never crossing ``target``.
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Callable, Mapping, Sequence
import numpy as np


EtaPredictorFn = Callable[[np.ndarray, np.ndarray, float, float], float]


@dataclass(frozen=True)
class EtaEvalResult:
    mae_s: float | None
    medae_s: float | None
    mape_pct: float | None
    coverage_ratio: float
    burst_false_alarms: int


def find_crossing_time(timestamps: Sequence[float], values: Sequence[float], target: float) -> float | None:
    """First timestamp where ``values >= target`` (assuming upward ramp toward ``target``)."""
    for t, v in zip(timestamps, values):
        if math.isfinite(float(v)) and float(v) >= target:
            return float(t)
    return None


def evaluate_eta_forecasters(
    ramp_timestamps: Sequence[float],
    ramp_values: Sequence[float],
    ramp_start_ts: float,
    predictors: Mapping[str, EtaPredictorFn],
    target: float = 0.90,
    checkpoint_fractions: Sequence[float] = (0.30, 0.45, 0.60, 0.75, 0.85),
    burst_timestamps: Sequence[float] | None = None,
    burst_values: Sequence[float] | None = None,
    alert_horizon_s: float = 14400.0,
) -> dict[str, EtaEvalResult]:
    """Compare named ETA forecasters on a ramp-to-threshold trace and an optional burst trace."""
    ts = np.asarray(ramp_timestamps, dtype=np.float64)
    ys = np.asarray(ramp_values, dtype=np.float64)
    t_cross = find_crossing_time(ts[ts >= ramp_start_ts], ys[ts >= ramp_start_ts], target)
    if t_cross is None or t_cross <= ramp_start_ts:
        raise ValueError("ramp_values never crossed target after ramp_start_ts")

    span = t_cross - ramp_start_ts
    checkpoints = [ramp_start_ts + f * span for f in checkpoint_fractions]

    b_ts = np.asarray(burst_timestamps, dtype=np.float64) if burst_timestamps is not None else None
    b_ys = np.asarray(burst_values, dtype=np.float64) if burst_values is not None else None

    out: dict[str, EtaEvalResult] = {}
    for name, pred_fn in predictors.items():
        abs_errors: list[float] = []
        pct_errors: list[float] = []
        finite_hits = 0

        for cp in checkpoints:
            idx = int(np.searchsorted(ts, cp, side="right"))
            if idx < 2:
                continue
            t_eval = float(ts[idx - 1])
            true_eta = max(1.0, t_cross - t_eval)
            pred_eta = float(pred_fn(ts[:idx], ys[:idx], t_eval, target))
            if math.isfinite(pred_eta):
                finite_hits += 1
                err = abs(pred_eta - true_eta)
                abs_errors.append(err)
                pct_errors.append(100.0 * err / true_eta)

        false_alarms = 0
        if b_ts is not None and b_ys is not None and len(b_ts) >= 4:
            for j in range(4, len(b_ts) + 1):
                t_b = float(b_ts[j - 1])
                eta_b = float(pred_fn(b_ts[:j], b_ys[:j], t_b, target))
                if math.isfinite(eta_b) and 0.0 <= eta_b <= alert_horizon_s:
                    false_alarms += 1

        out[name] = EtaEvalResult(
            mae_s=round(float(np.mean(abs_errors)), 2) if abs_errors else None,
            medae_s=round(float(np.median(abs_errors)), 2) if abs_errors else None,
            mape_pct=round(float(np.mean(pct_errors)), 2) if pct_errors else None,
            coverage_ratio=round(finite_hits / max(len(checkpoints), 1), 3),
            burst_false_alarms=false_alarms,
        )
    return out
