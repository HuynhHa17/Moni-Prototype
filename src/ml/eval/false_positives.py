"""False-positive rate evaluator over 24-48h quiet lab periods.

Subtracts any ``test_window_ranges`` intervals (fault-injection trials) and confirmed
``DOWN`` outage intervals from the observation span, then computes:
- total false-positive alert episodes per rule, and
- normalized false-positive rate per 24 quiet hours (``fp_per_24h``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Mapping, Sequence
import numpy as np

from eval.nab import merge_windows, rising_edges


@dataclass(frozen=True)
class QuietPeriodReport:
    quiet_hours: float
    total_fp: int
    fp_per_24h: float
    by_detector: dict[str, dict[str, float | int]]


def _is_excluded(t: float, excluded: Sequence[tuple[float, float]]) -> bool:
    for lo, hi in excluded:
        if lo <= t <= hi:
            return True
    return False


def compute_quiet_seconds(
    start_ts: float,
    end_ts: float,
    excluded_windows: Sequence[tuple[float, float]],
) -> float:
    """Net quiet duration inside [start_ts, end_ts] after subtracting merged excluded windows."""
    if end_ts <= start_ts:
        return 0.0
    merged = merge_windows(excluded_windows)
    excluded_s = 0.0
    for lo, hi in merged:
        c_lo = max(start_ts, lo)
        c_hi = min(end_ts, hi)
        if c_hi > c_lo:
            excluded_s += c_hi - c_lo
    return max(0.0, (end_ts - start_ts) - excluded_s)


def evaluate_quiet_episodes(
    start_ts: float,
    end_ts: float,
    episodes_by_rule: Mapping[str, Sequence[float]],
    excluded_windows: Sequence[tuple[float, float]] = (),
) -> QuietPeriodReport:
    """Count false positives from recorded ``episodes.starts_at`` timestamps grouped by rule."""
    merged = merge_windows(excluded_windows)
    quiet_s = compute_quiet_seconds(start_ts, end_ts, merged)
    quiet_h = quiet_s / 3600.0
    scale_24h = (86400.0 / quiet_s) if quiet_s > 0 else 0.0

    by_det: dict[str, dict[str, float | int]] = {}
    total_fp = 0
    for name, starts in sorted(episodes_by_rule.items()):
        fps = [
            float(t) for t in starts
            if start_ts <= float(t) <= end_ts and not _is_excluded(float(t), merged)
        ]
        cnt = len(fps)
        total_fp += cnt
        by_det[name] = {
            "fp_count": cnt,
            "fp_per_24h": round(cnt * scale_24h, 3),
        }

    return QuietPeriodReport(
        quiet_hours=round(quiet_h, 3),
        total_fp=total_fp,
        fp_per_24h=round(total_fp * scale_24h, 3),
        by_detector=by_det,
    )


def evaluate_quiet_traces(
    timestamps: Sequence[float],
    firing_by_detector: Mapping[str, Sequence[bool]],
    excluded_windows: Sequence[tuple[float, float]] = (),
) -> QuietPeriodReport:
    """Replay boolean firing traces over a 24-48h timeline and count rising-edge false alarms."""
    ts = np.asarray(timestamps, dtype=np.float64)
    if len(ts) < 2:
        return QuietPeriodReport(0.0, 0, 0.0, {})
    episodes = {
        name: rising_edges(ts, firing)
        for name, firing in firing_by_detector.items()
    }
    return evaluate_quiet_episodes(float(ts[0]), float(ts[-1]), episodes, excluded_windows)
