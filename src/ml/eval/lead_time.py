"""Lead-time evaluator: how many seconds earlier Moni-ML alerts fire before static thresholds.

Evaluates the four target fault scenarios specified in the research benchmark:
- ``mem-high``:        ML memory forecast/anomaly vs ``HostHighMemory`` (>90%, for: 3m)
- ``disk-full(-slow)``: ML ``DiskExhaustionForecast`` vs ``FilesystemAlmostFull`` (>90%, for: 2m)
- ``gpu-overheat``:    ML ``GpuThermalAnomaly`` vs ``GpuOverheat`` (>85 degC, for: 2m)
- ``container-oom``:   ML ``ContainerMemoryExhaustionForecast`` vs ``ContainerHighMemory`` / ``HostOomKill``
"""

from __future__ import annotations

from dataclasses import dataclass
import math
from typing import Mapping, Sequence
import numpy as np


SIMULATED_SCENARIOS: frozenset[str] = frozenset({"gpu-overheat", "gpu_overheat", "gpu-ecc", "gpu_ecc", "gpu-lost", "gpu_lost"})
SIMULATED_ALERTS: frozenset[str] = frozenset({"GpuOverheat", "GpuThermalAnomaly", "GpuEccDoubleBit", "GpuLost"})

SCENARIO_ALERT_PAIRS: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {
    "mem-high": (
        ("MemoryExhaustionForecast",),
        ("HostHighMemory", "HostOomKill"),
    ),
    "mem-leak": (
        ("MemoryExhaustionForecast",),
        ("HostHighMemory", "HostOomKill"),
    ),
    "host_memory_leak": (
        ("MemoryExhaustionForecast",),
        ("HostHighMemory", "HostOomKill"),
    ),
    "disk-full": (
        ("DiskExhaustionForecast",),
        ("FilesystemAlmostFull",),
    ),
    "disk-full-slow": (
        ("DiskExhaustionForecast",),
        ("FilesystemAlmostFull",),
    ),
    "disk_slow_fill": (
        ("DiskExhaustionForecast",),
        ("FilesystemAlmostFull",),
    ),
    "db-degrade": (
        ("ServiceMultimodalAnomaly",),
        ("WorkloadDatabaseDown", "ContainerHighMemory", "ContainerDown"),
    ),
    "db_multimodal_degrade": (
        ("ServiceMultimodalAnomaly",),
        ("WorkloadDatabaseDown", "ContainerHighMemory", "ContainerDown"),
    ),
    "cpu-anomaly": (
        ("HostCpuSeasonalAnomaly",),
        ("CpuUsageAnomaly", "HostHighCpu"),
    ),
    "container-oom": (
        ("ContainerMemoryExhaustionForecast", "ServiceMultimodalAnomaly"),
        ("ContainerHighMemory", "HostOomKill", "ContainerRestarting", "ContainerDown"),
    ),
    "gpu-overheat": (
        ("GpuThermalAnomaly",),
        ("GpuOverheat",),
    ),
}


@dataclass(frozen=True)
class EpisodeRecord:
    alertname: str
    starts_at: float
    host: str = ""
    service: str = ""


@dataclass(frozen=True)
class LeadTimeTrial:
    scenario: str
    trial_start: float
    trial_end: float
    ml_fired_at: float | None
    static_fired_at: float | None

    @property
    def lead_seconds(self) -> float | None:
        """Positive = ML fired earlier than static rule by this many seconds."""
        if self.ml_fired_at is None or self.static_fired_at is None:
            return None
        return round(self.static_fired_at - self.ml_fired_at, 2)

    @property
    def ml_detection_delay_s(self) -> float | None:
        if self.ml_fired_at is None:
            return None
        return round(self.ml_fired_at - self.trial_start, 2)

    @property
    def static_detection_delay_s(self) -> float | None:
        if self.static_fired_at is None:
            return None
        return round(self.static_fired_at - self.trial_start, 2)


def measure_trial_from_episodes(
    scenario: str,
    trial_start: float,
    trial_end: float,
    episodes: Sequence[EpisodeRecord],
    ml_alerts: Sequence[str] | None = None,
    static_alerts: Sequence[str] | None = None,
    grace_after_end_s: float = 15.0,
) -> LeadTimeTrial:
    """Match the earliest ML and static episodes belonging to one ``test_windows`` trial.

    Only episodes firing while the trial is active (plus at most one 15s scrape cycle after
    ``trial_end``) belong to the trial; alerts occurring minutes after ``demo.sh stop`` (such
    as a service restart during post-trial cooldown) are excluded.
    """
    default_ml, default_static = SCENARIO_ALERT_PAIRS.get(scenario, ((), ()))
    ml_set = set(default_ml if ml_alerts is None else ml_alerts)
    st_set = set(default_static if static_alerts is None else static_alerts)

    hi = max(trial_end, trial_start) + grace_after_end_s
    ml_times = [
        ep.starts_at for ep in episodes
        if ep.alertname in ml_set and trial_start <= ep.starts_at <= hi
    ]
    st_times = [
        ep.starts_at for ep in episodes
        if ep.alertname in st_set and trial_start <= ep.starts_at <= hi
    ]
    return LeadTimeTrial(
        scenario=scenario,
        trial_start=trial_start,
        trial_end=trial_end,
        ml_fired_at=min(ml_times) if ml_times else None,
        static_fired_at=min(st_times) if st_times else None,
    )


def measure_trial_from_traces(
    scenario: str,
    trial_start: float,
    timestamps: Sequence[float],
    ml_firing: Sequence[bool],
    static_firing: Sequence[bool],
) -> LeadTimeTrial:
    """Measure lead time directly from simulated/recorded boolean alert traces."""
    ts = np.asarray(timestamps, dtype=np.float64)
    ml = np.asarray(ml_firing, dtype=bool)
    st = np.asarray(static_firing, dtype=bool)

    in_window = ts >= trial_start
    ml_hits = ts[in_window & ml]
    st_hits = ts[in_window & st]
    return LeadTimeTrial(
        scenario=scenario,
        trial_start=trial_start,
        trial_end=float(ts[-1]) if len(ts) else trial_start,
        ml_fired_at=float(ml_hits[0]) if len(ml_hits) else None,
        static_fired_at=float(st_hits[0]) if len(st_hits) else None,
    )


def summarize_lead_times(trials: Sequence[LeadTimeTrial]) -> dict[str, dict[str, float | int | None]]:
    """Group trials by scenario and compute median/mean lead time in seconds."""
    grouped: dict[str, list[LeadTimeTrial]] = {}
    for tr in trials:
        grouped.setdefault(tr.scenario, []).append(tr)

    summary: dict[str, dict[str, float | int | None]] = {}
    for scen, items in sorted(grouped.items()):
        leads = [t.lead_seconds for t in items if t.lead_seconds is not None]
        ml_delays = [t.ml_detection_delay_s for t in items if t.ml_detection_delay_s is not None]
        st_delays = [t.static_detection_delay_s for t in items if t.static_detection_delay_s is not None]
        summary[scen] = {
            "trials": len(items),
            "ml_detected": sum(1 for t in items if t.ml_fired_at is not None),
            "static_detected": sum(1 for t in items if t.static_fired_at is not None),
            "median_lead_s": round(float(np.median(leads)), 2) if leads else None,
            "mean_lead_s": round(float(np.mean(leads)), 2) if leads else None,
            "median_ml_delay_s": round(float(np.median(ml_delays)), 2) if ml_delays else None,
            "median_static_delay_s": round(float(np.median(st_delays)), 2) if st_delays else None,
        }
    return summary
