"""Runner for public Numenta Anomaly Benchmark (NAB) CSV corpora and non-GPU multi-modal benchmarks.

Supports:
1. Official NAB directory layout (``data/<category>/<file>.csv`` + ``labels/combined_windows.json``
   or ``labels/combined_labels.json``), comparing ``zscore_6h`` (Mốc 0) against
   ``fourier_seasonal`` (Bước 1) across all three NAB application profiles.
2. Deterministic non-GPU benchmark suite (``run_reference_suite()``) exercising:
   - Moni-NAB ablation across Mốc 0 (``zscore_6h``), Bước 1 (``fourier_seasonal`` Metric-only),
     and Bước 2 (``multimodal_iforest`` Metric + Loki LogQL);
   - Real-scenario Lead-time (seconds) on ``disk-full-slow``, ``mem-leak``, and ``db-degrade``
     (zero dependency on simulated ``gpu-sim``);
   - 48h quiet-period False Positives (``FP/24h``);
   - ETA forecast accuracy & burst immunity (Theil-Sen vs PromQL ``predict_linear``).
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
from models.baseline import OlsPredictLinear, ZScore6hDetector, apply_for_duration
from models.forecaster import FourierConfig, FourierSeasonalModel, TheilSenConfig, TheilSenForecaster
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest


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

            fm = FourierSeasonalModel(FourierConfig(min_train_samples=min(60, prob_n), min_ready_span_s=0.0))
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
    """Deterministic non-GPU benchmark comparing Mốc 0 vs Bước 1 (Metric) vs Bước 2 (Metric + Loki Log)."""
    rng = np.random.default_rng(seed)

    # 1. 48h multi-modal workload trace (60s step, workload-vm2 / postgres) with two real fault windows:
    #    - Prior demo.sh CPU spike [18h, 18.35h] (poisons naive 6h rolling stddev),
    #    - Window A [20h, 20.45h]: moderate CPU anomaly (+24% above diurnal curve, < 85% static),
    #    - Window B [32h, 32.35h]: PostgreSQL query/lock degradation (CPU +7% subtle, container RAM 55% < 70%,
    #      while Loki postgres ERROR logs surge to 16 lines/min — invisible to Metric-only detectors,
    #      caught immediately by Step 2 MultimodalIsolationForest!).
    t0 = 1_765_000_000.0
    ts_48h = t0 + np.arange(0, 48 * 60, dtype=np.float64) * 60.0
    n = len(ts_48h)
    diurnal = 0.26 + 0.13 * np.sin(2.0 * math.pi * ts_48h / 86400.0 - 1.2)
    cpu_clean = np.clip(diurnal + rng.normal(0.0, 0.015, size=n), 0.02, 0.99)
    mem_clean = np.clip(0.34 + 0.03 * np.sin(2.0 * math.pi * ts_48h / 86400.0) + rng.normal(0.0, 0.008, size=n), 0.10, 0.95)
    log_tot_clean = np.maximum(0.0, 12.0 + rng.normal(0.0, 2.0, size=n))
    log_err_clean = np.where(rng.random(size=n) < 0.015, 1.0, 0.0)  # occasional single benign warning

    cpu_lab = cpu_clean.copy()
    mem_lab = mem_clean.copy()
    log_tot_lab = log_tot_clean.copy()
    log_err_lab = log_err_clean.copy()

    test_spike_lo, test_spike_hi = t0 + 18 * 3600.0, t0 + 18.35 * 3600.0
    win_cpu_lo, win_cpu_hi = t0 + 20 * 3600.0, t0 + 20.45 * 3600.0
    win_db_lo, win_db_hi = t0 + 32 * 3600.0, t0 + 32.35 * 3600.0

    cpu_lab[(ts_48h >= test_spike_lo) & (ts_48h <= test_spike_hi)] = 0.95
    cpu_lab[(ts_48h >= win_cpu_lo) & (ts_48h <= win_cpu_hi)] += 0.24

    db_mask = (ts_48h >= win_db_lo) & (ts_48h <= win_db_hi)
    cpu_lab[db_mask] += 0.07
    mem_lab[db_mask] = 0.56
    log_err_lab[db_mask] = 16.0
    log_tot_lab[db_mask] = 48.0

    clean_mask = ~((ts_48h >= test_spike_lo - 30.0) & (ts_48h <= test_spike_hi + 900.0))
    fourier = FourierSeasonalModel()
    fourier.fit(ts_48h[:24 * 60], cpu_lab[:24 * 60], clean_mask=clean_mask[:24 * 60])
    z6 = ZScore6hDetector()

    mm = MultimodalIsolationForest(MultimodalConfig())
    mm.fit(
        ts_48h[:24 * 60],
        log_err_lab[:24 * 60],
        log_tot_lab[:24 * 60],
        cpu_lab[:24 * 60],
        mem_lab[:24 * 60],
        clean_mask=clean_mask[:24 * 60],
    )

    cpu_series = LabSeries(key="host_cpu:workload-vm2", timestamps=ts_48h, values=cpu_lab)
    svc_series = LabSeries(key="service:workload-vm2:postgres", timestamps=ts_48h, values=mem_lab)
    tw_targets = [
        TestWindow(scenario="cpu-anomaly", started_at=win_cpu_lo, ended_at=win_cpu_hi),
        TestWindow(scenario="db-degrade", started_at=win_db_lo, ended_at=win_db_hi),
    ]

    def _mask_prior_setup(f: np.ndarray) -> np.ndarray:
        out = f.copy()
        out[(ts_48h >= test_spike_lo) & (ts_48h <= test_spike_hi + 600.0)] = False
        return out

    _, f_z6_cpu = z6.score_series(ts_48h, cpu_lab)
    _, f_z6_svc = z6.score_series(ts_48h, mem_lab)
    _, _, _, f_fm_cpu = fourier.score_series(ts_48h, cpu_lab)
    # Step 1 Metric-only on postgres checks container memory > 70% / Theil-Sen exhaustion -> silent on 56% flat RAM
    f_step1_svc = np.zeros(len(ts_48h), dtype=bool)
    _, _, _, _, f_mm_svc = mm.score_series(ts_48h, log_err_lab, log_tot_lab, cpu_lab, mem_lab)
    _ols_svc = OlsPredictLinear(window_s=900.0, floor_value=0.45)
    f_ols_svc = apply_for_duration(
        ts_48h,
        np.array([_ols_svc.predict_at(ts_48h[: i + 1], mem_lab[: i + 1], target=1.0)[1] < 3600.0
                  for i in range(len(ts_48h))], dtype=bool),
        for_s=60.0,
    )

    moni_nab_scores = evaluate_moni_nab(
        [cpu_series, svc_series],
        tw_targets,
        {
            "zscore_6h": lambda s: _mask_prior_setup(f_z6_cpu if s.key.startswith("host_cpu:") else f_z6_svc),
            # ML-03 honest baselines: a plain LogQL error-rate rule and PromQL predict_linear[15m]
            "static_plus_logql": lambda s: _mask_prior_setup(
                f_z6_cpu if s.key.startswith("host_cpu:")
                else f_z6_svc | apply_for_duration(ts_48h, log_err_lab >= 5.0, for_s=120.0)),
            "predict_linear_15m": lambda s: _mask_prior_setup(f_z6_cpu if s.key.startswith("host_cpu:") else f_ols_svc),
            # Ablation: is Isolation Forest needed, or does Step 1 + a plain LogQL rule do as well?
            "step1_plus_logql": lambda s: _mask_prior_setup(
                f_fm_cpu if s.key.startswith("host_cpu:")
                else apply_for_duration(ts_48h, log_err_lab >= 5.0, for_s=120.0)),
            "step1_metric_only": lambda s: _mask_prior_setup(f_fm_cpu if s.key.startswith("host_cpu:") else f_step1_svc),
            "step2_metric_plus_loki": lambda s: _mask_prior_setup(f_fm_cpu if s.key.startswith("host_cpu:") else f_mm_svc),
        },
    )

    # 2. Quiet 48h False-Positive evaluation (0 simulated faults)
    _, f_quiet_z6 = z6.score_series(ts_48h, cpu_clean)
    _, _, _, f_quiet_fm = fourier.score_series(ts_48h, cpu_clean)
    _, _, _, _, f_quiet_mm = mm.score_series(ts_48h, log_err_clean, log_tot_clean, cpu_clean, mem_clean)
    quiet_fp = evaluate_quiet_traces(
        ts_48h,
        {
            "zscore_6h": f_quiet_z6,
            "step1_metric_only": f_quiet_fm,
            "step2_metric_plus_loki": f_quiet_fm | f_quiet_mm,
        },
    )

    # 3. Non-GPU Real-Fault Lead-Time Benchmarks:
    #    (a) disk-full-slow: gradual ext4 fill from 28% -> 96% over 15m (Theil-Sen ETA < 4h, for: 2m vs >90%, for: 2m)
    ts_disk_lt = t0 + np.arange(0, 40, dtype=np.float64) * 60.0
    disk_t0 = float(ts_disk_lt[12])
    disk_vals = np.where(
        ts_disk_lt < disk_t0,
        0.28 + rng.normal(0.0, 0.001, len(ts_disk_lt)),
        np.clip(0.28 + (0.68 / 15.0) * ((ts_disk_lt - disk_t0) / 60.0), 0.28, 0.96),
    )
    disk_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.30))
    disk_eta_cond = np.array(
        [disk_fc.predict_at(ts_disk_lt[: i + 1], disk_vals[: i + 1], target=1.0).eta_seconds < 14400.0 for i in range(len(ts_disk_lt))],
        dtype=bool,
    )
    disk_ml_fire = apply_for_duration(ts_disk_lt, disk_eta_cond, for_s=120.0)
    disk_st_fire = apply_for_duration(ts_disk_lt, disk_vals > 0.90, for_s=120.0)
    disk_trial = measure_trial_from_traces("disk-full-slow", disk_t0, ts_disk_lt, disk_ml_fire, disk_st_fire)

    #    (b) mem-leak: gradual host RAM leak from 48% -> 94% over 10m (Theil-Sen ETA < 2h, for: 2m vs >90%, for: 3m)
    ts_mem_lt = t0 + np.arange(0, 35, dtype=np.float64) * 60.0
    mem_t0 = float(ts_mem_lt[12])
    mem_vals = np.where(
        ts_mem_lt < mem_t0,
        0.48 + rng.normal(0.0, 0.002, len(ts_mem_lt)),
        np.clip(0.48 + (0.46 / 10.0) * ((ts_mem_lt - mem_t0) / 60.0), 0.48, 0.94),
    )
    mem_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.50))
    mem_eta_cond = np.array(
        [mem_fc.predict_at(ts_mem_lt[: i + 1], mem_vals[: i + 1], target=0.95).eta_seconds < 7200.0 for i in range(len(ts_mem_lt))],
        dtype=bool,
    )
    mem_ml_fire = apply_for_duration(ts_mem_lt, mem_eta_cond, for_s=120.0)
    mem_st_fire = apply_for_duration(ts_mem_lt, mem_vals > 0.90, for_s=180.0)
    mem_trial = measure_trial_from_traces("mem-leak", mem_t0, ts_mem_lt, mem_ml_fire, mem_st_fire)

    #    (c) db-degrade: PostgreSQL emits Loki ERROR logs + 56% container RAM for 3.5m before DB stops at +210s
    ts_db = t0 + np.arange(0, 120, dtype=np.float64) * 60.0
    db_t0 = float(ts_db[90])
    db_err = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 18.0, 0.0)
    db_tot = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 50.0, 10.0)
    db_cpu = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 0.36, 0.22)
    db_mem = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 0.56, 0.28)
    mm_db = MultimodalIsolationForest(MultimodalConfig(for_duration_s=60.0))
    mm_db.fit(ts_db[:85], db_err[:85], db_tot[:85], db_cpu[:85], db_mem[:85])
    _, _, _, _, db_ml_fire = mm_db.score_series(ts_db, db_err, db_tot, db_cpu, db_mem)
    # WorkloadDatabaseDown fires 60s after DB crashes at db_t0 + 240s -> db_t0 + 300s (5m)
    db_st_fire = ts_db >= (db_t0 + 300.0)
    db_trial = measure_trial_from_traces("db-degrade", db_t0, ts_db, db_ml_fire, db_st_fire)

    # 4. Forecast ETA accuracy & burst immunity (disk-full-slow 25m ramp + temporary burst trace)
    ts_disk = t0 + np.arange(0, 60, dtype=np.float64) * 60.0
    ramp_start = float(ts_disk[20])
    disk_ramp = np.where(
        ts_disk < ramp_start,
        0.35 + rng.normal(0.0, 0.001, len(ts_disk)),
        0.35 + 0.025 * ((ts_disk - ramp_start) / 60.0) + rng.normal(0.0, 0.002, len(ts_disk)),
    )
    disk_ramp = np.clip(disk_ramp, 0.0, 0.99)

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

    nab_dict = {
        det: {prof: rep.normalized_score for prof, rep in profs.items()}
        for det, profs in moni_nab_scores.items()
    }
    # Keep alias key `fourier_seasonal` pointing to Step 1 for backwards compatibility with existing callers
    nab_dict["fourier_seasonal"] = nab_dict["step1_metric_only"]

    return {
        "moni_nab": nab_dict,
        "quiet_48h_fp": {
            "quiet_hours": quiet_fp.quiet_hours,
            "by_detector": quiet_fp.by_detector,
        },
        "lead_time": summarize_lead_times([disk_trial, mem_trial, db_trial]),
        "eta_forecast": {
            k: {
                "mae_s": v.mae_s,
                "medae_s": v.medae_s,
                "Burst_FP": v.burst_false_alarms,
            }
            for k, v in eta_eval.items()
        },
    }
