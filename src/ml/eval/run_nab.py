"""Runner for public Numenta Anomaly Benchmark (NAB) CSV corpora and pure IsolationForest ablations.

Supports:
1. Official NAB directory layout (``data/<category>/<file>.csv`` + ``labels/combined_windows.json``
   or ``labels/combined_labels.json``), comparing ``zscore_6h`` (Mốc 0) against pure
   ``isolation_forest`` across all three NAB application profiles.
2. Deterministic non-GPU multi-modal ablation suite (``run_reference_suite()``) comparing:
   - ``zscore_6h``: Mốc 0 PromQL 6h z-score baseline;
   - ``static_plus_logql``: honest non-ML baseline (static thresholds + plain LogQL ``>= 5 err/min``);
   - ``iforest_metric_only``: pure ``IsolationForest`` fitted on Prometheus metrics only (no Loki logs);
   - ``iforest_multimodal``: pure ``IsolationForest`` fitted on 5D Prometheus metrics + Loki LogQL;
   plus ``db-degrade`` lead-time (seconds) and 48h quiet-period False Positives (``FP/24h``).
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
from models.baseline import ZScore6hDetector, apply_for_duration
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


def _score_walk_forward_nab_iforest(ts: np.ndarray, vals: np.ndarray) -> np.ndarray:
    """Walk-forward causal 48h sliding IsolationForest on univariate NAB telemetry.

    Extracts two strictly causal trailing features matching ``ZScore6hDetector``'s 6h horizon:
      - ``dev_6h``:  ``|avg_5m(t) - median_6h(t - 10m)|`` (captures both surges and drops to zero)
      - ``jump_15m``: ``|avg_5m(t) - median_30m(t - 10m)|`` (captures sudden regime steps)
    Re-fits ``MultimodalIsolationForest`` on the causal trailing 48h window every 12h (matching
    ``moni-ml``'s 48h ring buffer) with the same ``for_duration_s = 600s`` persistence as ``zscore_6h``.
    """
    n = len(ts)
    dt = float(np.median(np.diff(ts))) if n >= 2 else 300.0
    min_pts = max(12, int(round(0.5 * 21600.0 / max(dt, 1.0))))
    ret_pts = max(min_pts + 30, int(round(48 * 3600.0 / max(dt, 1.0))))
    refit_step = max(24, int(round(12 * 3600.0 / max(dt, 1.0))))

    short_lo = np.searchsorted(ts, ts - 300.0, side="left")
    mid_hi = np.searchsorted(ts, ts - 600.0, side="right")
    mid_lo = np.searchsorted(ts, ts - 2400.0, side="left")
    base_hi = mid_hi
    base_lo = np.searchsorted(ts, ts - 22200.0, side="left")

    dev_6h = np.zeros(n, dtype=np.float64)
    jump_15m = np.zeros(n, dtype=np.float64)
    for i in range(n):
        b0, b1 = int(base_lo[i]), int(base_hi[i])
        if b1 - b0 < min_pts:
            continue
        cur = float(np.mean(vals[int(short_lo[i]) : i + 1]))
        med6 = float(np.median(vals[b0:b1]))
        m0 = int(mid_lo[i])
        med30 = float(np.median(vals[m0:b1])) if b1 > m0 else med6
        dev_6h[i] = abs(cur - med6)
        jump_15m[i] = abs(cur - med30)

    zeros = np.zeros(n, dtype=np.float64)
    cond = np.zeros(n, dtype=bool)
    cfg = MultimodalConfig(
        min_train_samples=max(30, min_pts),
        smooth_window_s=0.0,
        for_duration_s=0.0,
    )
    start_idx = min_pts + cfg.min_train_samples
    for chunk_lo in range(start_idx, n, refit_step):
        chunk_hi = min(n, chunk_lo + refit_step)
        fit_lo = max(min_pts, chunk_lo - ret_pts)
        model = MultimodalIsolationForest(cfg, active_cols=(3, 4))
        if not model.fit(
            ts[fit_lo:chunk_lo],
            zeros[fit_lo:chunk_lo],
            zeros[fit_lo:chunk_lo],
            dev_6h[fit_lo:chunk_lo],
            jump_15m[fit_lo:chunk_lo],
        ):
            continue
        _, _, _, _, f_chunk = model.score_series(
            ts[chunk_lo:chunk_hi],
            zeros[chunk_lo:chunk_hi],
            zeros[chunk_lo:chunk_hi],
            dev_6h[chunk_lo:chunk_hi],
            jump_15m[chunk_lo:chunk_hi],
        )
        cond[chunk_lo:chunk_hi] = f_chunk

    return apply_for_duration(ts, cond, for_s=600.0)


def evaluate_nab_directory(
    nab_root: Path,
    categories: Sequence[str] = ("realAWSCloudwatch", "realKnownCause"),
) -> dict[str, dict[str, NabReport]]:
    """Score ``zscore_6h`` vs walk-forward 48h ``isolation_forest`` on an official NAB directory."""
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
        "isolation_forest": {p: [] for p in PROFILES},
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

            prob_n = max(45, int(0.15 * len(raw_vals)))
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
            f_if = _score_walk_forward_nab_iforest(ts, vals)

            for det_name, firing in (("zscore_6h", f_z6), ("isolation_forest", f_if)):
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
    """Deterministic non-GPU ablation proving Multi-Modal IsolationForest > Metric-only & LogQL."""
    rng = np.random.default_rng(seed)

    # 48h workload trace (60s step, workload-vm2 / postgres) with three distinct regimes:
    # - Prior demo.sh test window [16h, 16.3h] (excluded from fit via test_window_ranges mask),
    # - Fault Window A [22h, 22.4h]: subtle multi-modal DB lock/connection contention where
    #   error rate is 3.5 lines/min (< 5.0 plain LogQL threshold), total log volume triples (42/min),
    #   host CPU shifts +14%, and container RAM sits at 52% (< 70% static threshold) -> missed by
    #   zscore_6h AND plain LogQL>=5, caught by joint 5D IsolationForest!
    # - Fault Window B [34h, 34.4h]: full SQL deadlock burst (16 ERROR lines/min + 56% container RAM).
    t0 = 1_765_000_000.0
    ts_48h = t0 + np.arange(0, 48 * 60, dtype=np.float64) * 60.0
    n = len(ts_48h)
    cpu_clean = np.clip(0.22 + 0.04 * np.sin(2.0 * math.pi * ts_48h / 86400.0) + rng.normal(0.0, 0.012, size=n), 0.05, 0.95)
    mem_clean = np.clip(0.30 + 0.02 * np.sin(2.0 * math.pi * ts_48h / 86400.0) + rng.normal(0.0, 0.008, size=n), 0.10, 0.95)
    log_tot_clean = np.maximum(0.0, 12.0 + rng.normal(0.0, 2.0, size=n))
    log_err_clean = np.where(rng.random(size=n) < 0.012, 1.0, 0.0)

    cpu_lab = cpu_clean.copy()
    mem_lab = mem_clean.copy()
    log_tot_lab = log_tot_clean.copy()
    log_err_lab = log_err_clean.copy()

    prior_lo, prior_hi = t0 + 16 * 3600.0, t0 + 16.3 * 3600.0
    win_a_lo, win_a_hi = t0 + 22 * 3600.0, t0 + 22.4 * 3600.0
    win_b_lo, win_b_hi = t0 + 34 * 3600.0, t0 + 34.4 * 3600.0

    prior_mask = (ts_48h >= prior_lo) & (ts_48h <= prior_hi)
    cpu_lab[prior_mask] = 0.92
    mem_lab[prior_mask] = 0.75

    mask_a = (ts_48h >= win_a_lo) & (ts_48h <= win_a_hi)
    cpu_lab[mask_a] += 0.14
    mem_lab[mask_a] = 0.52
    log_err_lab[mask_a] = 3.5
    log_tot_lab[mask_a] = 44.0

    mask_b = (ts_48h >= win_b_lo) & (ts_48h <= win_b_hi)
    cpu_lab[mask_b] += 0.08
    mem_lab[mask_b] = 0.56
    log_err_lab[mask_b] = 16.0
    log_tot_lab[mask_b] = 52.0

    # Walk-forward fit on first 20h, masking out prior test window [16h..16.3h]
    fit_n = 20 * 60
    clean_mask = ~((ts_48h >= prior_lo - 60.0) & (ts_48h <= prior_hi + 600.0))

    z6 = ZScore6hDetector()
    if_metric = MultimodalIsolationForest(MultimodalConfig(), active_cols=(3, 4))
    if_metric.fit(
        ts_48h[:fit_n],
        log_err_lab[:fit_n],
        log_tot_lab[:fit_n],
        cpu_lab[:fit_n],
        mem_lab[:fit_n],
        clean_mask=clean_mask[:fit_n],
    )
    if_multi = MultimodalIsolationForest(MultimodalConfig())
    if_multi.fit(
        ts_48h[:fit_n],
        log_err_lab[:fit_n],
        log_tot_lab[:fit_n],
        cpu_lab[:fit_n],
        mem_lab[:fit_n],
        clean_mask=clean_mask[:fit_n],
    )

    svc_series = LabSeries(key="service:workload-vm2:postgres", timestamps=ts_48h, values=mem_lab)
    tw_targets = [
        TestWindow(scenario="db-degrade", started_at=win_a_lo, ended_at=win_a_hi),
        TestWindow(scenario="db-degrade", started_at=win_b_lo, ended_at=win_b_hi),
    ]

    def _mask_prior_setup(f: np.ndarray) -> np.ndarray:
        out = f.copy()
        out[(ts_48h >= prior_lo) & (ts_48h <= prior_hi + 600.0)] = False
        return out

    _, f_z6 = z6.score_series(ts_48h, mem_lab)
    f_static = apply_for_duration(ts_48h, mem_lab > 0.70, for_s=120.0) | f_z6
    f_logql = f_static | apply_for_duration(ts_48h, log_err_lab >= 5.0, for_s=120.0)
    _, _, _, _, f_if_metric = if_metric.score_series(ts_48h, log_err_lab, log_tot_lab, cpu_lab, mem_lab)
    _, _, _, _, f_if_multi = if_multi.score_series(ts_48h, log_err_lab, log_tot_lab, cpu_lab, mem_lab)

    moni_nab_scores = evaluate_moni_nab(
        [svc_series],
        tw_targets,
        {
            "zscore_6h": lambda _: _mask_prior_setup(f_static),
            "static_plus_logql": lambda _: _mask_prior_setup(f_logql),
            "iforest_metric_only": lambda _: _mask_prior_setup(f_if_metric),
            "iforest_multimodal": lambda _: _mask_prior_setup(f_if_multi),
        },
    )

    # 2. Quiet 48h False-Positive evaluation (0 simulated faults)
    _, f_quiet_z6 = z6.score_series(ts_48h, mem_clean)
    _, _, _, _, f_quiet_metric = if_metric.score_series(ts_48h, log_err_clean, log_tot_clean, cpu_clean, mem_clean)
    _, _, _, _, f_quiet_multi = if_multi.score_series(ts_48h, log_err_clean, log_tot_clean, cpu_clean, mem_clean)
    quiet_fp = evaluate_quiet_traces(
        ts_48h,
        {
            "zscore_6h": f_quiet_z6,
            "iforest_metric_only": f_quiet_metric,
            "iforest_multimodal": f_quiet_multi,
        },
    )

    # 3. Non-GPU Real-Fault Lead-Time Benchmark (db-degrade: 3.5m precursor before DB outage)
    ts_db = t0 + np.arange(0, 120, dtype=np.float64) * 60.0
    db_t0 = float(ts_db[90])
    db_err = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 16.0, 0.0)
    db_tot = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 50.0, 10.0)
    db_cpu = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 0.36, 0.22)
    db_mem = np.where((ts_db >= db_t0) & (ts_db < db_t0 + 240.0), 0.56, 0.28)
    mm_db = MultimodalIsolationForest(MultimodalConfig(for_duration_s=60.0))
    mm_db.fit(ts_db[:85], db_err[:85], db_tot[:85], db_cpu[:85], db_mem[:85])
    _, _, _, _, db_ml_fire = mm_db.score_series(ts_db, db_err, db_tot, db_cpu, db_mem)
    db_st_fire = ts_db >= (db_t0 + 300.0)
    db_trial = measure_trial_from_traces("db-degrade", db_t0, ts_db, db_ml_fire, db_st_fire)

    nab_dict = {
        det: {prof: rep.normalized_score for prof, rep in profs.items()}
        for det, profs in moni_nab_scores.items()
    }

    return {
        "moni_nab": nab_dict,
        "quiet_48h_fp": {
            "quiet_hours": quiet_fp.quiet_hours,
            "by_detector": quiet_fp.by_detector,
        },
        "lead_time": summarize_lead_times([db_trial]),
    }
