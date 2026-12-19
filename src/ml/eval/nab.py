"""Official Numenta Anomaly Benchmark (NAB) scoring implementation (Lavin & Ahmad, 2015).

Implements the asymmetric scaled sigmoid scoring function over ground-truth anomaly
windows and normalizes against the ``null`` (0.0) and ``perfect`` (100.0) detectors
across the three standard NAB application profiles:
- ``standard``:      A_TP = 1.0, A_FP = 0.11, A_FN = 1.0
- ``reward_low_FP``: A_TP = 1.0, A_FP = 0.22, A_FN = 1.0
- ``reward_low_FN``: A_TP = 1.0, A_FP = 0.11, A_FN = 2.0
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Iterable, Sequence
import numpy as np


@dataclass(frozen=True)
class NabProfile:
    name: str
    tp_weight: float
    fp_weight: float
    fn_weight: float


PROFILES: dict[str, NabProfile] = {
    "standard": NabProfile("standard", tp_weight=1.0, fp_weight=0.11, fn_weight=1.0),
    "reward_low_FP": NabProfile("reward_low_FP", tp_weight=1.0, fp_weight=0.22, fn_weight=1.0),
    "reward_low_FN": NabProfile("reward_low_FN", tp_weight=1.0, fp_weight=0.11, fn_weight=2.0),
}


def _raw_sigmoid(rel_pos: float) -> float:
    """NAB scaled sigmoid: sigma(y) = 2 / (1 + exp(5 * y)) - 1."""
    if rel_pos >= 20.0:
        return -1.0
    if rel_pos <= -20.0:
        return 1.0
    return 2.0 / (1.0 + math.exp(5.0 * rel_pos)) - 1.0


_MAX_TP_RAW = _raw_sigmoid(-1.0)  # ~0.9866142981514303 at left edge of window (y = -1)


def nab_point_value(rel_pos: float) -> float:
    """Normalized NAB sigmoid value in [-1.0, +1.0].

    - Inside window: ``rel_pos`` in [-1.0, 0.0] -> value in [0.0, +1.0] (+1.0 at window start).
    - After window:  ``rel_pos`` > 0.0          -> value in [-1.0, 0.0).
    """
    val = _raw_sigmoid(rel_pos) / _MAX_TP_RAW
    return max(-1.0, min(1.0, val))


def merge_windows(windows: Sequence[tuple[float, float]]) -> list[tuple[float, float]]:
    """Sort and merge overlapping ground-truth windows [start, end]."""
    cleaned = sorted((float(a), float(b)) for a, b in windows if float(b) >= float(a))
    if not cleaned:
        return []
    merged = [cleaned[0]]
    for a, b in cleaned[1:]:
        prev_a, prev_b = merged[-1]
        if a <= prev_b:
            merged[-1] = (prev_a, max(prev_b, b))
        else:
            merged.append((a, b))
    return merged


def rising_edges(timestamps: Sequence[float], firing: Sequence[bool]) -> list[float]:
    """Extract episode start instants (0 -> 1 transitions) from a boolean alert trace.

    Prometheus alerts stay ``firing=True`` throughout an episode; scoring episode start
    timestamps prevents a valid alert held across recovery from being counted as dozens
    of repeated false positives after the anomaly window ends.
    """
    out: list[float] = []
    prev = False
    for t, f in zip(timestamps, firing):
        cur = bool(f)
        if cur and not prev:
            out.append(float(t))
        prev = cur
    return out


@dataclass(frozen=True)
class TraceScore:
    raw_score: float
    null_score: float
    perfect_score: float
    tp_windows: int
    fn_windows: int
    fp_detections: int


@dataclass(frozen=True)
class NabReport:
    profile: str
    normalized_score: float  # 0..100 (100 = oracle, 0 = null detector; can be < 0 if FP-heavy)
    raw_score: float
    null_score: float
    perfect_score: float
    tp_windows: int
    fn_windows: int
    fp_detections: int


def score_detections(
    detections: Iterable[float],
    windows: Sequence[tuple[float, float]],
    profile: NabProfile | str = "standard",
) -> TraceScore:
    """Score one time series given detection timestamps and ground-truth anomaly windows."""
    prof = PROFILES[profile] if isinstance(profile, str) else profile
    win_list = merge_windows(windows)
    dets = sorted(float(t) for t in detections if math.isfinite(float(t)))

    num_w = len(win_list)
    null_score = -num_w * prof.fn_weight
    perfect_score = num_w * prof.tp_weight

    window_best: list[float | None] = [None] * num_w
    fp_sum = 0.0
    fp_count = 0

    for t in dets:
        hit_idx: int | None = None
        for idx, (a, b) in enumerate(win_list):
            if a <= t <= b:
                hit_idx = idx
                break
        if hit_idx is not None:
            # First (earliest) detection inside window determines the window TP score.
            if window_best[hit_idx] is None:
                a, b = win_list[hit_idx]
                width = max(b - a, 1.0)
                rel_pos = (t - b) / width  # -1.0 at start a, 0.0 at end b
                window_best[hit_idx] = prof.tp_weight * max(0.0, nab_point_value(rel_pos))
        else:
            # False positive: distance from the nearest preceding anomaly window, if any.
            fp_count += 1
            prev_idx: int | None = None
            for idx, (_, b) in enumerate(win_list):
                if b < t:
                    prev_idx = idx
                else:
                    break
            if prev_idx is None:
                penalty = -1.0 * prof.fp_weight
            else:
                pa, pb = win_list[prev_idx]
                width = max(pb - pa, 1.0)
                rel_pos = (t - pb) / width  # > 0
                penalty = prof.fp_weight * min(0.0, nab_point_value(rel_pos))
            fp_sum += penalty

    tp_count = 0
    fn_count = 0
    raw = fp_sum
    for best in window_best:
        if best is None:
            fn_count += 1
            raw -= prof.fn_weight
        else:
            tp_count += 1
            raw += best

    return TraceScore(
        raw_score=raw,
        null_score=null_score,
        perfect_score=perfect_score,
        tp_windows=tp_count,
        fn_windows=fn_count,
        fp_detections=fp_count,
    )


def aggregate_nab(traces: Sequence[TraceScore], profile: str = "standard") -> NabReport:
    """Aggregate multiple series TraceScores into the corpus-level 0..100 NAB score."""
    raw = sum(t.raw_score for t in traces)
    null = sum(t.null_score for t in traces)
    perfect = sum(t.perfect_score for t in traces)
    tp = sum(t.tp_windows for t in traces)
    fn = sum(t.fn_windows for t in traces)
    fp = sum(t.fp_detections for t in traces)

    denom = perfect - null
    if denom <= 1e-12:
        # Corpus with zero ground-truth anomaly windows: 100 if 0 FP, else penalized.
        norm = 100.0 if fp == 0 else max(-100.0, 100.0 + raw * 10.0)
    else:
        norm = 100.0 * (raw - null) / denom

    return NabReport(
        profile=profile,
        normalized_score=round(norm, 2),
        raw_score=round(raw, 4),
        null_score=round(null, 4),
        perfect_score=round(perfect, 4),
        tp_windows=tp,
        fn_windows=fn,
        fp_detections=fp,
    )


def default_nab_windows_from_points(
    anomaly_timestamps: Sequence[float],
    series_start: float,
    series_end: float,
    num_points: int,
) -> list[tuple[float, float]]:
    """Official NAB rule when only point timestamps are given: total window width = 10% of series
    divided by number of anomalies, centered on each anomaly timestamp."""
    if not anomaly_timestamps:
        return []
    span = max(float(series_end) - float(series_start), 1.0)
    half_width = max(60.0, 0.05 * span / max(len(anomaly_timestamps), 1))
    windows = [
        (max(float(series_start), float(t) - half_width), min(float(series_end), float(t) + half_width))
        for t in anomaly_timestamps
    ]
    return merge_windows(windows)
