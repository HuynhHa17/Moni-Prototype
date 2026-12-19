"""Moni-NAB: evaluate anomaly detectors on real Moni lab series auto-labeled via ``test_windows``.

Maps each ``demo.sh`` scenario recorded in PostgreSQL ``test_windows`` to its ground-truth
metric series and interval ``[started_at, ended_at]``, then scores candidate detectors across
all three official NAB profiles (``standard``, ``reward_low_FP``, ``reward_low_FN``).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Callable, Mapping, Sequence
import numpy as np

from eval.nab import PROFILES, NabReport, TraceScore, aggregate_nab, rising_edges, score_detections


# Scenario -> metric key in Moni lab traces (matches collectors/prom_client.py metric keys).
SCENARIO_METRIC_MAP: dict[str, tuple[str, ...]] = {
    "cpu-high": ("host_cpu:workload-vm2",),
    "host_high_cpu": ("host_cpu:workload-vm2",),
    "cpu-anomaly": ("host_cpu:workload-vm2",),
    "cpu_usage_anomaly": ("host_cpu:workload-vm2",),
    "db-degrade": ("host_cpu:workload-vm2",),
    "db_multimodal_degrade": ("host_cpu:workload-vm2",),
    "mem-high": ("host_mem:workload-vm2", "host_cpu:workload-vm2"),
    "host_high_memory": ("host_mem:workload-vm2", "host_cpu:workload-vm2"),
    "mem-leak": ("host_mem:workload-vm2", "host_cpu:workload-vm2"),
    "host_memory_leak": ("host_mem:workload-vm2", "host_cpu:workload-vm2"),
    "disk-full": ("disk_usage:workload-vm2:/mnt/moni-disktest",),
    "disk_almost_full": ("disk_usage:workload-vm2:/mnt/moni-disktest",),
    "disk-full-slow": ("disk_usage:workload-vm2:/mnt/moni-disktest",),
    "disk_slow_fill": ("disk_usage:workload-vm2:/mnt/moni-disktest",),
    "container-oom": ("container_mem:workload-vm2:postgres", "host_cpu:workload-vm2"),
    "caddy-down": ("host_cpu:cloud-workload",),
    "gpu-overheat": ("gpu_temp:workload-vm2:0",),
    "gpu_overheat": ("gpu_temp:workload-vm2:0",),
}


@dataclass(frozen=True)
class TestWindow:
    scenario: str
    started_at: float
    ended_at: float
    run_id: str = ""
    trial: int | None = None


@dataclass(frozen=True)
class LabSeries:
    key: str
    timestamps: np.ndarray
    values: np.ndarray
    covariate: np.ndarray | None = None  # e.g. GPU_UTIL for gpu_temp residual detector


def build_moni_nab_windows(
    series_keys: Sequence[str],
    test_windows: Sequence[TestWindow],
    tail_pad_s: float = 120.0,
) -> dict[str, list[tuple[float, float]]]:
    """Build per-series ground-truth anomaly windows from ``test_windows`` rows.

    ``tail_pad_s`` accounts for physical cooldown / Prometheus scrape lag right after
    ``demo.sh <scenario> stop`` (e.g. GPU cooling down with tau=120s).
    """
    windows_by_key: dict[str, list[tuple[float, float]]] = {k: [] for k in series_keys}
    for tw in test_windows:
        targets = SCENARIO_METRIC_MAP.get(tw.scenario, ())
        hi = max(tw.ended_at, tw.started_at + 60.0) + tail_pad_s
        for key in targets:
            if key in windows_by_key:
                windows_by_key[key].append((float(tw.started_at), float(hi)))
    return windows_by_key


DetectorFn = Callable[[LabSeries], Sequence[bool]]


def evaluate_moni_nab(
    corpus: Sequence[LabSeries],
    test_windows: Sequence[TestWindow],
    detectors: Mapping[str, DetectorFn],
    tail_pad_s: float = 120.0,
) -> dict[str, dict[str, NabReport]]:
    """Run every named detector on ``corpus`` and return ``{detector_name: {profile: NabReport}}``."""
    windows_map = build_moni_nab_windows([s.key for s in corpus], test_windows, tail_pad_s=tail_pad_s)
    results: dict[str, dict[str, NabReport]] = {}

    for det_name, det_fn in detectors.items():
        per_profile_traces: dict[str, list[TraceScore]] = {p: [] for p in PROFILES}
        for series in corpus:
            firing = det_fn(series)
            det_times = rising_edges(series.timestamps, firing)
            gt_windows = windows_map.get(series.key, [])
            for prof_name in PROFILES:
                per_profile_traces[prof_name].append(
                    score_detections(det_times, gt_windows, profile=prof_name)
                )
        results[det_name] = {
            prof_name: aggregate_nab(traces, profile=prof_name)
            for prof_name, traces in per_profile_traces.items()
        }
    return results
