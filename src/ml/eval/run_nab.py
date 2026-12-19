"""Runner for public Numenta Anomaly Benchmark (NAB) CSV corpora and reproducible benchmarks.

Supports:
1. Official NAB directory layout (``data/<category>/<file>.csv`` + ``labels/combined_windows.json``
   or ``labels/combined_labels.json``), comparing ``zscore_6h`` (Mốc 0) against
   ``fourier_seasonal`` (Bước 1) across all three NAB application profiles.
2. Deterministic benchmark suite (``run_reference_suite()``) exercising NAB, Moni-NAB,
   lead-time (seconds), 48h quiet false positives, and ETA error (Theil-Sen vs predict_linear).
"""

from __future__ import annotations

import csv
from datetime import datetime, timezone
import json
import math
from pathlib import Path
from typing import Sequence
import numpy as np

from eval.false_positives import evaluate_quiet_traces
from eval.forecast_eval import evaluate_eta_forecasters
from eval.lead_time import measure_trial_from_traces, summarize_lead_times
from eval.moni_nab import LabSeries, TestWindow, evaluate_moni_nab
from eval.nab import (
    PROFILES,
    NabReport,
    TraceScore,
    aggregate_nab,
    default_nab_windows_from_points,
    rising_edges,
    score_detections,
)
from models.baseline import OlsPredictLinear, ZScore6hConfig, ZScore6hDetector, apply_for_duration
from models.forecaster import FourierConfig, FourierSeasonalModel, TheilSenConfig, TheilSenForecaster
from models.residual import FirstOrderResidualModel, ResidualConfig


def _parse_iso_ts(text: str) -> float:
    s = text.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.fromisoformat(s)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def load_nab_csv(csv_path: Path) -> tuple[np.ndarray, np.ndarray]:
    """Read a 2-column ``timestamp,value`` NAB CSV into float64 arrays (epoch_s, values)."""
    ts_list: list[float] = []
    val_list: list[float] = []
    with csv_path.open("r", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            ts_list.append(_parse_iso_ts(row["timestamp"]))
            val_list.append(float(row["value"]))
    return np.asarray(ts_list, dtype=np.float64), np.asarray(val_list, dtype=np.float64)


def evaluate_nab_directory(
    nab_root: Path,
    categories: Sequence[str] = ("realAWSCloudwatch", "realKnownCause"),
) -> dict[str, dict[str, NabReport]]:
    """Score ``zscore_6h`` vs ``fourier_seasonal`` on an official NAB repository directory."""
    data_dir = nab_root / "data"
    win_file = nab_root / "labels" / "combined_windows.json"
    lbl_file = nab_root / "labels" / "combined_labels.json"

    if win_file.is_file():
        raw_windows = json.loads(win_file.read_text(encoding="utf-8"))
        use_windows = True
    elif lbl_file.is_file():
        raw_windows = json.loads(lbl_file.read_text(encoding="utf-8"))
        use_windows = False
    else:
        raise FileNotFoundError(f"NAB labels not found under {nab_root / 'labels'}")

    traces_by_det: dict[str, dict[str, list[TraceScore]]] = {
        "zscore_6h": {p: [] for p in PROFILES},
        "fourier_seasonal": {p: [] for p in PROFILES},
    }

    for cat in categories:
        cat_dir = data_dir / cat
        if not cat_dir.is_dir():
            continue
        for csv_path in sorted(cat_dir.glob("*.csv")):
            rel_key = f"{cat}/{csv_path.name}"
            if rel_key not in raw_windows:
                continue
            ts, raw_vals = load_nab_csv(csv_path)
            if len(ts) < 60:
                continue

            # Normalize arbitrary NAB units (%, degF, req/s) onto [0, 1] using probationary first 15%
            prob_n = max(30, int(0.15 * len(raw_vals)))
            p5, p95 = np.quantile(raw_vals[:prob_n], [0.05, 0.95])
            scale = max(float(p95 - p5), 1e-3)
            vals = (raw_vals - float(p5)) / scale

            if use_windows:
                gt_wins = [(_parse_iso_ts(a), _parse_iso_ts(b)) for a, b in raw_windows[rel_key]]
            else:
                pts = [_parse_iso_ts(p) for p in raw_windows[rel_key]]
                gt_wins = default_nab_windows_from_points(pts, float(ts[0]), float(ts[-1]), len(ts))

            z6 = ZScore6hDetector()
            _, f_z6 = z6.score_series(ts, vals)

            fm = FourierSeasonalModel(FourierConfig(min_train_samples=min(60, prob_n)))
            fm.fit(ts[:prob_n], vals[:prob_n])
            _, _, _, f_fm = fm.score_series(ts, vals)

            for det_name, firing in (("zscore_6h", f_z6), ("fourier_seasonal", f_fm)):
                dets = rising_edges(ts, firing)
                for prof in PROFILES:
                    traces_by_det[det_name][prof].append(score_detections(dets, gt_wins, profile=prof))

    return {
        det_name: {
            prof: aggregate_nab(traces_by_det[det_name][prof], profile=prof)
            for prof in PROFILES
        }
        for det_name in traces_by_det
    }


def run_reference_suite(seed: int = 42) -> dict:
    """Deterministic benchmark exercising all 5 evaluation metrics without external network."""
    rng = np.random.default_rng(seed)

    # 1. 48h diurnal CPU trace (60s step) with:
    #    - an injected test window [18h, 18.5h] (cpu-high 95% that poisons naive 6h stddev),
    #    - a moderate anomaly [20h, 20.4h] (+22% above daytime baseline, < 85% static).
    t0 = 1_765_000_000.0
    ts_48h = t0 + np.arange(0, 48 * 60, dtype=np.float64) * 60.0
    diurnal = 0.28 + 0.14 * np.sin(2.0 * math.pi * ts_48h / 86400.0 - 1.2)
    cpu_clean = np.clip(diurnal + rng.normal(0.0, 0.015, size=len(ts_48h)), 0.02, 0.99)

    cpu_lab = cpu_clean.copy()
    test_spike_lo, test_spike_hi = t0 + 18 * 3600.0, t0 + 18.35 * 3600.0
    anom_lo, anom_hi = t0 + 20 * 3600.0, t0 + 20.45 * 3600.0
    cpu_lab[(ts_48h >= test_spike_lo) & (ts_48h <= test_spike_hi)] = 0.95
    cpu_lab[(ts_48h >= anom_lo) & (ts_48h <= anom_hi)] += 0.24

    clean_mask = ~((ts_48h >= test_spike_lo - 30.0) & (ts_48h <= test_spike_hi + 900.0))
    fourier = FourierSeasonalModel()
    fourier.fit(ts_48h[:24 * 60], cpu_lab[:24 * 60], clean_mask=clean_mask[:24 * 60])
    z6 = ZScore6hDetector()

    # Mask out the synthetic setup test spike when scoring detection of the target anomaly window
    series = LabSeries(key="host_cpu:workload-vm2", timestamps=ts_48h, values=cpu_lab)
    tw_target = [TestWindow(scenario="cpu-anomaly", started_at=anom_lo, ended_at=anom_hi)]

    def _run_z6(s: LabSeries):
        _, f = z6.score_series(s.timestamps, s.values)
        # Ignore detections during the prior setup spike itself so we evaluate post-spike blindness
        f = f.copy()
        f[(s.timestamps >= test_spike_lo) & (s.timestamps <= test_spike_hi + 600.0)] = False
        return f

    def _run_fourier(s: LabSeries):
        _, _, _, f = fourier.score_series(s.timestamps, s.values)
        f = f.copy()
        f[(s.timestamps >= test_spike_lo) & (s.timestamps <= test_spike_hi + 600.0)] = False
        return f

    moni_nab_scores = evaluate_moni_nab([series], tw_target, {"zscore_6h": _run_z6, "fourier_seasonal": _run_fourier})

    # 2. Quiet 48h False-Positive evaluation (day/night swing without anomalies)
    _, f_quiet_z6 = z6.score_series(ts_48h, cpu_clean)
    _, _, _, f_quiet_fm = fourier.score_series(ts_48h, cpu_clean)
    quiet_fp = evaluate_quiet_traces(ts_48h, {"zscore_6h": f_quiet_z6, "fourier_seasonal": f_quiet_fm})

    # 3. Lead-time on GPU fan fault (15s step, matching Prometheus scrape_interval & gpu_sim.py)
    ts_gpu = t0 + np.arange(0, 600, dtype=np.float64) * 15.0  # 150 minutes
    util_gpu = np.where((np.arange(len(ts_gpu)) // 80) % 2 == 0, 82.0, 3.0) + rng.normal(0.0, 1.5, len(ts_gpu))
    util_gpu = np.clip(util_gpu, 0.0, 100.0)
    temp_gpu = np.empty(len(ts_gpu), dtype=np.float64)
    temp_state = 33.0
    fault_t0 = float(ts_gpu[480])  # fault injected while GPU is idle (~3% util)
    for i, t in enumerate(ts_gpu):
        target_c = 32.0 + 0.5 * float(util_gpu[i])
        if t >= fault_t0:
            target_c = max(95.0, target_c + 30.0)
        temp_state += (target_c - temp_state) * (1.0 - math.exp(-15.0 / 120.0))
        temp_gpu[i] = temp_state + float(rng.normal(0.0, 0.6))

    res_model = FirstOrderResidualModel(ResidualConfig(for_duration_s=30.0))
    res_model.fit(ts_gpu[:450], util_gpu[:450], temp_gpu[:450])
    _, _, _, gpu_ml_firing = res_model.score_series(ts_gpu, util_gpu, temp_gpu)
    gpu_static_firing = apply_for_duration(ts_gpu, temp_gpu > 85.0, for_s=120.0)  # GpuOverheat > 85C, for: 2m
    gpu_trial = measure_trial_from_traces("gpu-overheat", fault_t0, ts_gpu, gpu_ml_firing, gpu_static_firing)

    # 4. Forecast ETA accuracy & burst immunity (disk-full-slow 25m ramp + temporary burst trace)
    ts_disk = t0 + np.arange(0, 60, dtype=np.float64) * 60.0
    ramp_start = float(ts_disk[20])
    disk_ramp = np.where(
        ts_disk < ramp_start,
        0.35 + rng.normal(0.0, 0.001, len(ts_disk)),
        0.35 + 0.025 * ((ts_disk - ramp_start) / 60.0) + rng.normal(0.0, 0.002, len(ts_disk)),
    )
    disk_ramp = np.clip(disk_ramp, 0.0, 0.99)

    # Temporary burst trace: disk sits at 45%, spikes to 62% for 2 minutes, then file is deleted back to 45%
    disk_burst = np.full(30, 0.45, dtype=np.float64) + rng.normal(0.0, 0.001, 30)
    disk_burst[15:17] = [0.55, 0.63]
    ts_burst = t0 + np.arange(0, 30, dtype=np.float64) * 60.0

    ols_15m = OlsPredictLinear(window_s=900.0, floor_value=0.25)
    ts_fc = TheilSenForecaster(TheilSenConfig(short_window_s=900.0, long_window_s=3600.0, floor_value=0.25))

    eta_eval = evaluate_eta_forecasters(
        ramp_timestamps=ts_disk,
        ramp_values=disk_ramp,
        ramp_start_ts=ramp_start,
        predictors={
            "predict_linear_15m": lambda t, y, now, tgt: ols_15m.predict_at(t, y, now, tgt)[1],
            "theil_sen": lambda t, y, now, tgt: ts_fc.predict_at(t, y, now, tgt).eta_seconds,
        },
        target=0.90,
        burst_timestamps=ts_burst,
        burst_values=disk_burst,
        alert_horizon_s=7200.0,
    )

    return {
        "moni_nab": {
            det: {prof: rep.normalized_score for prof, rep in profs.items()}
            for det, profs in moni_nab_scores.items()
        },
        "quiet_48h_fp": {
            "quiet_hours": quiet_fp.quiet_hours,
            "by_detector": quiet_fp.by_detector,
        },
        "lead_time": summarize_lead_times([gpu_trial]),
        "eta_forecast": {
            k: {
                "mae_s": v.mae_s,
                "medae_s": v.medae_s,
                "Burst_FP": v.burst_false_alarms,
            }
            for k, v in eta_eval.items()
        },
    }
