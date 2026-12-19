"""Command-line interface for Moni-ML research evaluation suite (NAB, Moni-NAB, Lead-time, FP, ETA).

By default, simulated GPU trials (``gpu-overheat``, ``gpu-ecc``, ``gpu-lost``) are excluded so
benchmark numbers reflect 100% real OS, container, network, cloud, and Loki log workloads across
VM1, VM2, and EC2 (pass ``--include-simulated`` only if you explicitly want ``gpu-sim`` included).

Usage examples:
  python3 src/ml/eval/cli.py --self-check
  python3 src/ml/eval/cli.py --nab-dir /path/to/NAB
  python3 src/ml/eval/cli.py --live --prom-url http://prometheus:9090 --loki-url http://loki:3100 --hours 48
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import sys
import time
import urllib.parse
import urllib.request
import numpy as np

ML_ROOT = Path(__file__).resolve().parents[1]
if str(ML_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_ROOT))

from collectors.loki_client import LokiClient, STEP2_LOKI_QUERIES  # noqa: E402
from eval.false_positives import evaluate_quiet_episodes  # noqa: E402
from eval.lead_time import (  # noqa: E402
    EpisodeRecord,
    SCENARIO_ALERT_PAIRS,
    SIMULATED_ALERTS,
    SIMULATED_SCENARIOS,
    measure_trial_from_episodes,
    summarize_lead_times,
)
from eval.moni_nab import LabSeries, TestWindow, evaluate_moni_nab  # noqa: E402
from eval.run_nab import evaluate_nab_directory, run_reference_suite  # noqa: E402
from models.baseline import OlsPredictLinear, ZScore6hDetector, apply_for_duration  # noqa: E402

# ML-03: honest baselines. A plain LogQL rule ("ERROR lines per minute >= N for 2m") is what a
# team would write without ML; predict_linear over 15m is PromQL's built-in forecaster.
LOGQL_ERR_PER_MIN = 5.0
LOGQL_FOR_S = 120.0
from models.forecaster import FourierConfig, FourierSeasonalModel, OlsExhaustionForecaster, TheilSenConfig, TheilSenForecaster  # noqa: E402
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest  # noqa: E402
from storage.ring_store import RingStore  # noqa: E402


# ML-04: what to look at when a trial's ML alert did not fire. Each entry: label -> PromQL whose
# value over the trial window says whether the model was ready and how close it came.
TRIAL_PROBES: dict[str, dict[str, str]] = {
    "db-degrade": {
        "model_ready_max": 'max(moni_ml_model_ready{model="multimodal_iforest",host="workload-vm2"})',
        "multimodal_z_max": 'max(moni_ml_multimodal_zscore{host="workload-vm2"})',
        "log_err_per_min_max": 'max(moni_ml_log_error_rate_per_minute{host="workload-vm2"})',
    },
    "mem-leak": {
        "model_ready_max": 'max(moni_ml_model_ready{model="memory_exhaustion",host="workload-vm2"})',
        "eta_min_s": 'min(moni_ml_memory_exhaustion_eta_seconds{host="workload-vm2"})',
    },
    "disk-full-slow": {
        "model_ready_max": 'max(moni_ml_model_ready{model="disk_exhaustion",host="workload-vm2"})',
        "eta_min_s": 'min(moni_ml_disk_exhaustion_eta_seconds{host="workload-vm2",mountpoint="/mnt/moni-disktest"})',
    },
}


def _window_extreme(prom_url: str, expr: str, lo: float, hi: float) -> float | None:
    """max (or min, for min(...) expressions) of ``expr`` over [lo, hi] at 15s resolution."""
    rows = _fetch_prom_range(prom_url, expr, lo, hi, step_s=15)
    vals = [v for _, _, ys in rows for v in ys.tolist() if np.isfinite(v)]
    if not vals:
        return None
    return float(min(vals) if expr.lstrip().startswith("min(") else max(vals))


MIN_TRIAL_S = 60.0


def trial_exclusion_reasons(windows, details) -> list[str]:
    """ML-05: why a trial cannot count ("" = valid). Too short (aborted), overlapping another
    trial (two faults at once), or the ML model was not ready during it (cold start)."""
    out = []
    for i, tw in enumerate(windows):
        why = []
        if tw.ended_at - tw.started_at < MIN_TRIAL_S:
            why.append(f"ngắn hơn {MIN_TRIAL_S:.0f} s")
        if any(j != i and o.started_at < tw.ended_at and tw.started_at < o.ended_at
               for j, o in enumerate(windows)):
            why.append("chồng với lần thử khác")
        ready = details[i].get("model_ready_max") if i < len(details) else None
        if ready is not None and ready < 1.0:
            why.append("mô hình chưa sẵn sàng")
        out.append(", ".join(why))
    return out


def explain_trials(prom_url: str, trials, windows, episodes) -> list[dict]:
    """ML-04: one row per trial with when each alert fired and, for misses, why."""
    rows = []
    for tr, tw in zip(trials, windows):
        ml_names, _ = SCENARIO_ALERT_PAIRS.get(tw.scenario, ((), ()))
        carried = [ep.alertname for ep in episodes
                   if ep.alertname in ml_names and tw.started_at - 300.0 <= ep.starts_at < tw.started_at]
        row = {
            "scenario": tw.scenario,
            "run_id": tw.run_id,
            "start_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(tw.started_at)),
            "duration_s": round(tw.ended_at - tw.started_at, 1),
            "ml_delay_s": None if tr.ml_fired_at is None else round(tr.ml_fired_at - tw.started_at, 1),
            "static_delay_s": None if tr.static_fired_at is None else round(tr.static_fired_at - tw.started_at, 1),
            # an ML episode that started up to 5 min before the trial (keep_firing_for) is not a new one
            "ml_already_firing_before": sorted(set(carried)),
        }
        for label, expr in TRIAL_PROBES.get(tw.scenario, {}).items():
            try:
                row[label] = _window_extreme(prom_url, expr, tw.started_at, tw.ended_at + 15.0)
            except Exception:
                row[label] = None
        rows.append(row)
    return rows


def _fetch_prom_range(prom_url: str, expr: str, start_s: float, end_s: float, step_s: int = 60) -> list[tuple[dict, np.ndarray, np.ndarray]]:
    params = urllib.parse.urlencode({
        "query": expr,
        "start": f"{start_s:.0f}",
        "end": f"{end_s:.0f}",
        "step": f"{step_s}s",
    })
    url = f"{prom_url.rstrip('/')}/api/v1/query_range?{params}"
    with urllib.request.urlopen(url, timeout=20) as resp:
        payload = json.loads(resp.read().decode("utf-8"))
    out = []
    for item in payload.get("data", {}).get("result", []):
        pairs = item.get("values", [])
        if not pairs:
            continue
        ts = np.asarray([float(p[0]) for p in pairs], dtype=np.float64)
        ys = np.asarray([float(p[1]) for p in pairs], dtype=np.float64)
        out.append((item.get("metric", {}), ts, ys))
    return out


def run_live_evaluation(
    prom_url: str,
    pg_dsn: str = "",
    hours: float = 48.0,
    loki_url: str = "",
    include_simulated: bool = False,
    start_at: float | None = None,
    end_at: float | None = None,
    train_until: float | None = None,
) -> dict:
    """Evaluate Moni-NAB (Mốc 0 vs Bước 1 vs Bước 2), lead-time & quiet FP/24h on live lab data.

    ML-05: ``start_at``/``end_at`` fix the window so a rerun gives the same numbers;
    ``train_until`` switches Moni-NAB to walk-forward (fit before it, score after it).
    """
    from collectors.pg_mask import PgMaskReader

    now = float(end_at) if end_at is not None else time.time()
    start_s = float(start_at) if start_at is not None else now - hours * 3600.0
    hours = (now - start_s) / 3600.0

    test_windows: list[TestWindow] = []
    excluded_ranges: list[tuple[float, float]] = []
    episodes: list[EpisodeRecord] = []
    episodes_by_rule: dict[str, list[float]] = {}

    reader = PgMaskReader(dsn=pg_dsn) if pg_dsn else PgMaskReader.from_env()
    with reader._connect() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT scenario, EXTRACT(EPOCH FROM started_at),
                       EXTRACT(EPOCH FROM COALESCE(ended_at, NOW())),
                       run_id, trial
                FROM test_windows
                WHERE COALESCE(ended_at, NOW()) >= to_timestamp(%s)
                  AND started_at <= to_timestamp(%s)
                ORDER BY started_at
                """,
                (start_s, now),
            )
            for scen, s_ep, e_ep, run_id, trial in cur.fetchall():
                test_windows.append(TestWindow(str(scen), float(s_ep), float(e_ep), str(run_id or ""), trial))

            cur.execute(
                """
                SELECT EXTRACT(EPOCH FROM lo), EXTRACT(EPOCH FROM hi)
                FROM test_window_ranges
                WHERE hi >= to_timestamp(%s)
                """,
                (start_s,),
            )
            for lo, hi in cur.fetchall():
                excluded_ranges.append((float(lo), float(hi)))

            cur.execute(
                """
                SELECT alertname, EXTRACT(EPOCH FROM starts_at), COALESCE(host, ''), COALESCE(service, '')
                FROM episodes
                WHERE starts_at >= to_timestamp(%s) AND starts_at <= to_timestamp(%s)
                ORDER BY starts_at
                """,
                (start_s, now),
            )
            for alertname, st, host, svc in cur.fetchall():
                name_s = str(alertname)
                if not include_simulated and name_s in SIMULATED_ALERTS:
                    continue
                t_st = float(st)
                episodes.append(EpisodeRecord(name_s, t_st, str(host), str(svc)))
                episodes_by_rule.setdefault(name_s, []).append(t_st)

    # Determine earliest timestamp where Prometheus actually scraped job="ml" == 1
    first_ml_scrape_ts: float | None = None
    for _, ts_up, ys_up in _fetch_prom_range(prom_url, 'max(up{job="ml"})', start_s, now, step_s=30):
        live_pts = ts_up[ys_up >= 1.0]
        if len(live_pts):
            t_min = float(live_pts[0])
            if first_ml_scrape_ts is None or t_min < first_ml_scrape_ts:
                first_ml_scrape_ts = t_min

    # 1. Lead-time across recorded real (non-simulated) trials
    eligible_windows: list[TestWindow] = []
    pre_ml_trials_excluded = 0
    simulated_trials_excluded = 0
    for tw in test_windows:
        if not include_simulated and tw.scenario in SIMULATED_SCENARIOS:
            simulated_trials_excluded += 1
            continue
        if tw.scenario not in SCENARIO_ALERT_PAIRS:
            continue
        if first_ml_scrape_ts is not None and tw.ended_at < first_ml_scrape_ts:
            pre_ml_trials_excluded += 1
            continue
        eligible_windows.append(tw)

    trials = [
        measure_trial_from_episodes(tw.scenario, tw.started_at, tw.ended_at, episodes)
        for tw in eligible_windows
    ]
    trial_details = explain_trials(prom_url, trials, eligible_windows, episodes)
    # ML-05: lead time only from valid trials; every excluded trial says why.
    reasons = trial_exclusion_reasons(eligible_windows, trial_details)
    for row, why in zip(trial_details, reasons):
        row["excluded"] = why
    valid = [i for i, why in enumerate(reasons) if not why]
    trials_all = trials
    trials = [trials_all[i] for i in valid]
    eligible_all = eligible_windows
    eligible_windows = [eligible_all[i] for i in valid]
    lead_summary = summarize_lead_times(trials)

    # 2. Quiet-period false positives per 24h
    quiet_report = evaluate_quiet_episodes(start_s, now, episodes_by_rule, excluded_ranges)

    # 3. Signal-matched Moni-NAB across all 3 hosts (VM1, VM2, EC2):
    #    - host_cpu:<host>                         (CPU anomalies)
    #    - host_mem:workload-vm2                   (RAM leak / mem-high)
    #    - disk_usage:workload-vm2:/mnt/moni-disktest (disk-full / disk-full-slow)
    #    - service:workload-vm2:postgres           (db-degrade / container-oom: Metrics + Loki logs)
    non_sim_windows = [
        tw for tw in test_windows
        if include_simulated or tw.scenario not in SIMULATED_SCENARIOS
    ]
    corpus: list[LabSeries] = []
    cpu_by_host: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    mem_by_host: dict[str, tuple[np.ndarray, np.ndarray]] = {}

    for metric, ts, ys in _fetch_prom_range(prom_url, "avg by (host) (node:cpu_usage_ratio:rate2m)", start_s, now, step_s=60):
        host = metric.get("host", "")
        if host:
            corpus.append(LabSeries(key=f"host_cpu:{host}", timestamps=ts, values=ys))
            cpu_by_host[host] = (ts, ys)

    for metric, ts, ys in _fetch_prom_range(prom_url, "avg by (host) (node:memory_usage_ratio)", start_s, now, step_s=60):
        host = metric.get("host", "")
        if host:
            mem_by_host[host] = (ts, ys)
            if host == "workload-vm2":
                corpus.append(LabSeries(key="host_mem:workload-vm2", timestamps=ts, values=ys))

    for metric, ts, ys in _fetch_prom_range(
        prom_url,
        'node:filesystem_usage_ratio{host="workload-vm2",mountpoint="/mnt/moni-disktest"}',
        start_s,
        now,
        step_s=60,
    ):
        if len(ts) >= 15:
            corpus.append(LabSeries(key="disk_usage:workload-vm2:/mnt/moni-disktest", timestamps=ts, values=ys))

    pg_ctn_expr = (
        'max by (host) ('
        'container_memory_working_set_bytes{job="cadvisor",host="workload-vm2",container_label_com_docker_compose_service="postgres"} '
        '/ (container_spec_memory_limit_bytes{job="cadvisor",host="workload-vm2",container_label_com_docker_compose_service="postgres"} > 0)'
        ')'
    )
    for _, ts, ys in _fetch_prom_range(prom_url, pg_ctn_expr, start_s, now, step_s=60):
        if len(ts) >= 30:
            corpus.append(LabSeries(key="service:workload-vm2:postgres", timestamps=ts, values=ys))

    # Pull fast 6h Loki log error/total counts per (host, log_service)
    svc_log_err: dict[tuple[str, str], dict[float, float]] = {}
    svc_log_tot: dict[tuple[str, str], dict[float, float]] = {}
    loki_hosts: set[str] = set()
    eff_loki = loki_url or os.environ.get("LOKI_URL", "http://loki:3100")
    if eff_loki:
        try:
            loki_span_s = min(hours, 6.0) * 3600.0
            lc = LokiClient(eff_loki, max_backfill_s=loki_span_s)
            tmp_store = RingStore(":memory:", retention_s=loki_span_s)
            lc.sync_incremental(tmp_store, now=now, queries=STEP2_LOKI_QUERIES)
            for s in tmp_store.load_by_kind("log_error"):
                h, sv = s.labels.get("host", ""), s.labels.get("log_service", "")
                if h and sv:
                    loki_hosts.add(h)
                    b = svc_log_err.setdefault((h, sv), {})
                    for t, v in zip(s.timestamps, s.values):
                        b[float(t)] = float(v)
            for s in tmp_store.load_by_kind("log_total"):
                h, sv = s.labels.get("host", ""), s.labels.get("log_service", "")
                if h and sv:
                    loki_hosts.add(h)
                    b = svc_log_tot.setdefault((h, sv), {})
                    for t, v in zip(s.timestamps, s.values):
                        b[float(t)] = float(v)
            tmp_store.close()
        except Exception:
            pass

    nab_out = {}
    if corpus:
        z6 = ZScore6hDetector()
        mem_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.50))
        disk_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.30))
        ctn_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.45))

        def _clean_mask_for(ts_arr: np.ndarray) -> np.ndarray:
            mask = np.ones(len(ts_arr), dtype=bool)
            if train_until is not None:
                mask &= ts_arr < float(train_until)  # ML-05 walk-forward: learn only from the past
            for lo, hi in excluded_ranges:
                mask &= ~((ts_arr >= lo) & (ts_arr <= hi))
            return mask

        def _score_theil_sen_trace(ts_arr: np.ndarray, ys_arr: np.ndarray, fc, target: float, horizon_s: float, for_s: float) -> np.ndarray:
            floor = fc.cfg.floor_value if hasattr(fc, "cfg") else fc.floor_value
            cond = np.zeros(len(ts_arr), dtype=bool)
            for i in range(len(ts_arr)):
                lo_i = max(0, i - 180)
                if ys_arr[i] >= floor:
                    cond[i] = fc.predict_at(ts_arr[lo_i : i + 1], ys_arr[lo_i : i + 1], target=target).eta_seconds < horizon_s
            return apply_for_duration(ts_arr, cond, for_s=for_s)

        def _det_moc0(s: LabSeries) -> np.ndarray:
            if s.key.startswith("host_cpu:"):
                return z6.score_series(s.timestamps, s.values)[1]
            if s.key.startswith("host_mem:"):
                return apply_for_duration(s.timestamps, s.values > 0.90, for_s=180.0)
            if s.key.startswith("disk_usage:"):
                return apply_for_duration(s.timestamps, s.values > 0.90, for_s=120.0)
            return apply_for_duration(s.timestamps, s.values > 0.70, for_s=120.0)

        def _det_step1(s: LabSeries) -> np.ndarray:
            if s.key.startswith("host_cpu:"):
                mask = _clean_mask_for(s.timestamps)
                fm = FourierSeasonalModel(FourierConfig())
                if not fm.fit(s.timestamps, s.values, clean_mask=mask):
                    return np.zeros(len(s.timestamps), dtype=bool)
                return fm.score_series(s.timestamps, s.values)[3]
            if s.key.startswith("host_mem:"):
                return _score_theil_sen_trace(s.timestamps, s.values, mem_fc, target=0.95, horizon_s=7200.0, for_s=120.0)
            if s.key.startswith("disk_usage:"):
                return _score_theil_sen_trace(s.timestamps, s.values, disk_fc, target=1.0, horizon_s=14400.0, for_s=120.0)
            return _score_theil_sen_trace(s.timestamps, s.values, ctn_fc, target=1.0, horizon_s=3600.0, for_s=60.0)

        def _score_ols_trace(ts_arr: np.ndarray, ys_arr: np.ndarray, floor: float, target: float, horizon_s: float, for_s: float) -> np.ndarray:
            ols = OlsPredictLinear(window_s=900.0, floor_value=floor)
            cond = np.zeros(len(ts_arr), dtype=bool)
            for i in range(len(ts_arr)):
                cond[i] = ols.predict_at(ts_arr[: i + 1], ys_arr[: i + 1], target=target)[1] < horizon_s
            return apply_for_duration(ts_arr, cond, for_s=for_s)

        def _det_predict_linear(s: LabSeries) -> np.ndarray:
            """ML-03 baseline: same targets, horizons and for: as Step 1, PromQL predict_linear[15m]."""
            if s.key.startswith("host_cpu:"):
                return _det_moc0(s)
            if s.key.startswith("host_mem:"):
                return _score_ols_trace(s.timestamps, s.values, 0.50, 0.95, 7200.0, 120.0)
            if s.key.startswith("disk_usage:"):
                return _score_ols_trace(s.timestamps, s.values, 0.30, 1.0, 14400.0, 120.0)
            return _score_ols_trace(s.timestamps, s.values, 0.45, 1.0, 3600.0, 60.0)

        def _det_static_plus_logql(s: LabSeries) -> np.ndarray:
            """ML-03 baseline: Mốc 0 plus a plain LogQL error-rate rule on the service's logs."""
            f0 = _det_moc0(s)
            if not s.key.startswith("service:"):
                return f0
            _, host, svc = s.key.split(":", 2)
            err_map = svc_log_err.get((host, svc), {})
            if not err_map:
                return f0
            grid = np.floor(s.timestamps / 60.0) * 60.0
            err = np.asarray([err_map.get(float(t), 0.0) for t in grid], dtype=np.float64)
            return f0 | apply_for_duration(s.timestamps, err >= LOGQL_ERR_PER_MIN, for_s=LOGQL_FOR_S)

        def _det_step1_plus_logql(s: LabSeries) -> np.ndarray:
            """ML-03 ablation: Step 1 plus the plain LogQL rule, no Isolation Forest."""
            f1 = _det_step1(s)
            if not s.key.startswith("service:"):
                return f1
            return f1 | (_det_static_plus_logql(s) & ~_det_moc0(s))

        def _det_step2(s: LabSeries) -> np.ndarray:
            return _det_step1(s) | _mm_flags(s)

        def _det_step2_predict_linear(s: LabSeries) -> np.ndarray:
            """ML-04 variant: Step 2 with PromQL predict_linear[15m] in place of Theil-Sen.

            Live 19/12: predict_linear 46.6 vs Theil-Sen Step 1 25.6 on Moni-NAB, so test whether
            Fourier (CPU) + predict_linear (RAM/disk/container) + Isolation Forest beats Step 2."""
            if s.key.startswith("host_cpu:"):
                f = _det_step1(s)
            elif s.key.startswith("host_mem:"):
                f = _score_theil_sen_trace(s.timestamps, s.values, OlsExhaustionForecaster(floor_value=0.50), 0.95, 7200.0, 120.0)
            elif s.key.startswith("disk_usage:"):
                f = _score_theil_sen_trace(s.timestamps, s.values, OlsExhaustionForecaster(floor_value=0.30), 1.0, 14400.0, 120.0)
            else:
                f = _score_theil_sen_trace(s.timestamps, s.values, OlsExhaustionForecaster(floor_value=0.45), 1.0, 3600.0, 60.0)
            # ML-06: the same OlsExhaustionForecaster class the service runs, not a copy of it
            return f | _mm_flags(s)

        def _mm_flags(s: LabSeries) -> np.ndarray:
            f1 = np.zeros(len(s.timestamps), dtype=bool)
            if not s.key.startswith("service:"):
                return f1
            _, host, svc = s.key.split(":", 2)
            err_map = svc_log_err.get((host, svc), {})
            tot_map = svc_log_tot.get((host, svc), {})
            if not err_map and not tot_map:
                return f1
            # Evaluate MultimodalIsolationForest strictly within the covered Loki window
            loki_min_ts = min(list(tot_map.keys()) or list(err_map.keys()))
            sub = s.timestamps >= loki_min_ts
            if int(np.sum(sub)) < 45:
                return f1
            ts_sub = s.timestamps[sub]
            ys_sub = s.values[sub]
            ts_grid = np.floor(ts_sub / 60.0) * 60.0
            err_arr = np.asarray([err_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            tot_arr = np.asarray([tot_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            cpu_pair = cpu_by_host.get(host)
            cpu_arr = np.interp(ts_sub, cpu_pair[0], cpu_pair[1]) if cpu_pair else np.zeros_like(ys_sub)
            mask = _clean_mask_for(ts_sub)
            mm = MultimodalIsolationForest(MultimodalConfig())
            if not mm.fit(ts_sub, err_arr, tot_arr, cpu_arr, ys_sub, clean_mask=mask):
                return f1
            _, _, _, _, f_mm_sub = mm.score_series(ts_sub, err_arr, tot_arr, cpu_arr, ys_sub)
            f_mm_full = np.zeros(len(s.timestamps), dtype=bool)
            f_mm_full[sub] = f_mm_sub
            return f_mm_full

        detectors = {
            "zscore_6h": _det_moc0,
            "predict_linear_15m": _det_predict_linear,
            "static_plus_logql": _det_static_plus_logql,
            "step1_metric_only": _det_step1,
            "step1_plus_logql": _det_step1_plus_logql,
            "step2_metric_plus_loki": _det_step2,
            "step2_predict_linear": _det_step2_predict_linear,
        }
        nab_windows = non_sim_windows
        if train_until is not None:
            # score only after the split: flags and ground truth before it do not count
            split = float(train_until)
            nab_windows = [tw for tw in non_sim_windows if tw.started_at >= split]
            detectors = {
                name: (lambda fn: (lambda s: fn(s) & (s.timestamps >= split)))(fn)
                for name, fn in detectors.items()
            }
        scores = evaluate_moni_nab(corpus, nab_windows, detectors)
        nab_out = {
            det: {p: r.normalized_score for p, r in profs.items()}
            for det, profs in scores.items()
        }

    return {
        "hours_evaluated": hours,
        "hosts_evaluated": sorted(cpu_by_host.keys()),
        "loki_hosts_connected": sorted(loki_hosts),
        "test_windows_found": len(test_windows),
        # ML-03: how many trials each lead-time figure rests on, and how Moni-NAB was fitted.
        "trials_per_scenario": {
            sc: sum(1 for tw in eligible_windows if tw.scenario == sc)
            for sc in sorted({tw.scenario for tw in eligible_windows})
        },
        "moni_nab_fit": (
            "in-sample: Fourier/IsolationForest fit and scored on the same window" if train_until is None
            else "walk-forward: fit on data before train_until, scored after it"),
        "window_utc": [time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(start_s)),
                       time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now))],
        "train_until_utc": None if train_until is None else time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(train_until)),
        "excluded_trials": [
            {"run_id": r["run_id"], "scenario": r["scenario"], "why": r["excluded"]}
            for r in trial_details if r.get("excluded")
        ],
        "simulated_trials_excluded": simulated_trials_excluded,
        "pre_ml_trials_excluded": pre_ml_trials_excluded,
        "lead_time": lead_summary,
        "trial_details": trial_details,
        "quiet_fp": {
            "quiet_hours": quiet_report.quiet_hours,
            "total_fp": quiet_report.total_fp,
            "fp_per_24h": quiet_report.fp_per_24h,
            "by_detector": quiet_report.by_detector,
        },
        "moni_nab": nab_out,
    }


def _parse_when(value: str | None) -> float | None:
    """UTC ISO 8601 ('2026-12-19T09:00:00Z') or epoch seconds -> epoch seconds."""
    if not value:
        return None
    try:
        return float(value)
    except ValueError:
        from datetime import datetime, timezone
        return datetime.strptime(value.rstrip("Z"), "%Y-%m-%dT%H:%M:%S").replace(tzinfo=timezone.utc).timestamp()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Moni-ML evaluation & NAB benchmark suite")
    parser.add_argument("--self-check", action="store_true", help="Run deterministic non-GPU benchmark verification")
    parser.add_argument("--nab-dir", type=Path, help="Path to cloned official NAB repository")
    parser.add_argument("--live", action="store_true", help="Evaluate live VM1 Prometheus + Loki + PostgreSQL data")
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL")
    parser.add_argument("--loki-url", default="", help="Loki base URL (defaults to LOKI_URL env or http://loki:3100)")
    parser.add_argument("--pg-dsn", default="", help="PostgreSQL DSN (read-only grafana_ro)")
    parser.add_argument("--hours", type=float, default=48.0, help="Lookback window in hours for --live")
    parser.add_argument("--start", help="ML-05: fixed window start (UTC ISO like 2026-12-19T09:00:00Z, or epoch)")
    parser.add_argument("--end", help="ML-05: fixed window end (UTC ISO or epoch); default now")
    parser.add_argument("--train-until", help="ML-05: walk-forward split (UTC ISO or epoch)")
    parser.add_argument("--out", type=Path, help="ML-03: also write the --live JSON report to this file")
    parser.add_argument(
        "--include-simulated",
        action="store_true",
        help="Include simulated gpu-sim trials (excluded by default)",
    )
    args = parser.parse_args(argv)

    if args.self_check:
        report = run_reference_suite()
        print(json.dumps(report, indent=2, ensure_ascii=False))
        # Verify Step 2 > Step 1 > Mốc 0 and positive lead-time across 100% real non-GPU scenarios
        assert report["moni_nab"]["step2_metric_plus_loki"]["standard"] > report["moni_nab"]["step1_metric_only"]["standard"]
        assert report["moni_nab"]["step1_metric_only"]["standard"] > report["moni_nab"]["zscore_6h"]["standard"]
        assert report["lead_time"]["disk-full-slow"]["median_lead_s"] > 180.0
        assert report["lead_time"]["mem-leak"]["median_lead_s"] > 180.0
        assert report["lead_time"]["db-degrade"]["median_lead_s"] > 120.0
        assert report["eta_forecast"]["theil_sen"]["Burst_FP"] < report["eta_forecast"]["predict_linear_15m"]["Burst_FP"]
        return 0

    if args.nab_dir:
        res = evaluate_nab_directory(args.nab_dir)
        out = {
            det: {prof: rep.__dict__ for prof, rep in profs.items()}
            for det, profs in res.items()
        }
        print(json.dumps(out, indent=2, ensure_ascii=False))
        return 0

    if args.live:
        if not args.pg_dsn and not os.environ.get("MONI_ML_PG_HOST") and not os.environ.get("MONI_ML_PG_DSN"):
            parser.error("--live requires --pg-dsn or MONI_ML_PG_HOST environment variables")
        report = run_live_evaluation(
            args.prom_url,
            args.pg_dsn,
            args.hours,
            loki_url=args.loki_url,
            include_simulated=args.include_simulated,
            start_at=_parse_when(args.start),
            end_at=_parse_when(args.end),
            train_until=_parse_when(args.train_until),
        )
        report["generated_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        text = json.dumps(report, indent=2, ensure_ascii=False)
        print(text)
        if args.out:
            args.out.write_text(text + "\n", encoding="utf-8")
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
