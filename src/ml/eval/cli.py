"""Command-line interface for Moni-ML pure IsolationForest evaluation suite (NAB, Moni-NAB, Lead-time, FP).

By default, simulated GPU trials (``gpu-overheat``, ``gpu-ecc``, ``gpu-lost``) are excluded so
benchmark numbers reflect 100% real OS, container, network, cloud, and Loki log workloads across
VM1, VM2, and EC2. Unattended live trial batches are executed via ``run_trials.sh``.

Usage examples:
  python3 src/ml/eval/cli.py --self-check
  python3 src/ml/eval/cli.py --print-trial-plan
  python3 src/ml/eval/cli.py --nab-dir /path/to/NAB
  python3 src/ml/eval/cli.py --live --prom-url http://prometheus:9090 --loki-url http://loki:3100 --hours 48
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import time
import urllib.parse
import urllib.request
import numpy as np

ML_ROOT = Path(__file__).resolve().parents[1]
TRIAL_SCRIPT = Path(__file__).resolve().parent / "run_trials.sh"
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
from models.baseline import ZScore6hDetector, apply_for_duration  # noqa: E402
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest  # noqa: E402
from storage.ring_store import RingStore  # noqa: E402

# Honest non-ML baseline: plain LogQL error-rate threshold ("ERROR lines per minute >= 5 for 2m").
LOGQL_ERR_PER_MIN = 5.0
LOGQL_FOR_S = 120.0

# Diagnostic PromQL probes recorded per trial so any missed detection explains why.
TRIAL_PROBES: dict[str, dict[str, str]] = {
    "db-degrade": {
        "model_ready_max": 'max(moni_ml_model_ready{model="multimodal_iforest",host="workload-vm2"})',
        "iforest_score_max": 'max(moni_ml_iforest_score{host="workload-vm2"})',
        "iforest_z_max": 'max(moni_ml_iforest_zscore{host="workload-vm2"})',
        "log_err_per_min_max": 'max(moni_ml_log_error_rate_per_minute{host="workload-vm2"})',
    },
    "container-oom": {
        "model_ready_max": 'max(moni_ml_model_ready{model="multimodal_iforest",host="workload-vm2"})',
        "iforest_score_max": 'max(moni_ml_iforest_score{host="workload-vm2"})',
        "iforest_z_max": 'max(moni_ml_iforest_zscore{host="workload-vm2"})',
    },
}

MIN_TRIAL_S = 60.0


def _window_extreme(prom_url: str, expr: str, lo: float, hi: float) -> float | None:
    """max (or min, for min(...) expressions) of ``expr`` over [lo, hi] at 15s resolution."""
    rows = _fetch_prom_range(prom_url, expr, lo, hi, step_s=15)
    vals = [v for _, _, ys in rows for v in ys.tolist() if np.isfinite(v)]
    if not vals:
        return None
    return float(min(vals) if expr.lstrip().startswith("min(") else max(vals))


def trial_exclusion_reasons(windows, details) -> list[str]:
    """Explain why a trial cannot count ("" = valid): aborted (<60s), overlapping, or cold-start."""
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
    """Return one diagnostic dict per trial with detection delays, carry-over, and peak scores."""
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
    """Evaluate pure Multi-Modal IsolationForest vs Metric-only & plain LogQL on live lab data."""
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

    first_ml_scrape_ts: float | None = None
    for _, ts_up, ys_up in _fetch_prom_range(prom_url, 'max(up{job="ml"})', start_s, now, step_s=30):
        live_pts = ts_up[ys_up >= 1.0]
        if len(live_pts):
            t_min = float(live_pts[0])
            if first_ml_scrape_ts is None or t_min < first_ml_scrape_ts:
                first_ml_scrape_ts = t_min

    # 1. Lead-time across valid real trials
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
    reasons = trial_exclusion_reasons(eligible_windows, trial_details)
    for row, why in zip(trial_details, reasons):
        row["excluded"] = why
    valid = [i for i, why in enumerate(reasons) if not why]
    trials = [trials[i] for i in valid]
    eligible_windows = [eligible_windows[i] for i in valid]
    lead_summary = summarize_lead_times(trials)

    # 2. Quiet-period false positives per 24h
    quiet_report = evaluate_quiet_episodes(start_s, now, episodes_by_rule, excluded_ranges)

    # 3. Multi-modal Moni-NAB ablation across VM1, VM2, EC2
    cpu_by_host: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    for metric, ts, ys in _fetch_prom_range(prom_url, "avg by (host) (node:cpu_usage_ratio:rate2m)", start_s, now, step_s=60):
        host = metric.get("host", "")
        if host:
            cpu_by_host[host] = (ts, ys)

    corpus: list[LabSeries] = []
    pg_ctn_expr = (
        'max by (host) ('
        'container_memory_working_set_bytes{job="cadvisor",host="workload-vm2",container_label_com_docker_compose_service="postgres"} '
        '/ (container_spec_memory_limit_bytes{job="cadvisor",host="workload-vm2",container_label_com_docker_compose_service="postgres"} > 0)'
        ')'
    )
    for _, ts, ys in _fetch_prom_range(prom_url, pg_ctn_expr, start_s, now, step_s=60):
        if len(ts) >= 30:
            corpus.append(LabSeries(key="service:workload-vm2:postgres", timestamps=ts, values=ys))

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
    target_windows = [
        tw for tw in test_windows
        if tw.scenario in ("db-degrade", "db_multimodal_degrade", "container-oom")
    ]
    if corpus:
        z6 = ZScore6hDetector()

        def _clean_mask_for(ts_arr: np.ndarray) -> np.ndarray:
            mask = np.ones(len(ts_arr), dtype=bool)
            if train_until is not None:
                mask &= ts_arr < float(train_until)
            for lo, hi in excluded_ranges:
                mask &= ~((ts_arr >= lo) & (ts_arr <= hi))
            return mask

        def _det_moc0(s: LabSeries) -> np.ndarray:
            return apply_for_duration(s.timestamps, s.values > 0.70, for_s=120.0) | z6.score_series(s.timestamps, s.values)[1]

        def _det_static_plus_logql(s: LabSeries) -> np.ndarray:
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

        def _iforest_flags(s: LabSeries, active_cols: tuple[int, ...] | None) -> np.ndarray:
            f_empty = np.zeros(len(s.timestamps), dtype=bool)
            if not s.key.startswith("service:"):
                return f_empty
            _, host, svc = s.key.split(":", 2)
            err_map = svc_log_err.get((host, svc), {})
            tot_map = svc_log_tot.get((host, svc), {})
            if active_cols is None and not err_map and not tot_map:
                return f_empty
            if tot_map or err_map:
                loki_min_ts = min(list(tot_map.keys()) or list(err_map.keys()))
                sub = s.timestamps >= loki_min_ts
            else:
                sub = np.ones(len(s.timestamps), dtype=bool)
            if int(np.sum(sub)) < 45:
                return f_empty
            ts_sub = s.timestamps[sub]
            ys_sub = s.values[sub]
            ts_grid = np.floor(ts_sub / 60.0) * 60.0
            err_arr = np.asarray([err_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            tot_arr = np.asarray([tot_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            cpu_pair = cpu_by_host.get(host)
            cpu_arr = np.interp(ts_sub, cpu_pair[0], cpu_pair[1]) if cpu_pair else np.zeros_like(ys_sub)
            mask = _clean_mask_for(ts_sub)
            mm = MultimodalIsolationForest(MultimodalConfig(), active_cols=active_cols)
            if not mm.fit(ts_sub, err_arr, tot_arr, cpu_arr, ys_sub, clean_mask=mask):
                return f_empty
            _, _, _, _, f_sub = mm.score_series(ts_sub, err_arr, tot_arr, cpu_arr, ys_sub)
            f_full = np.zeros(len(s.timestamps), dtype=bool)
            f_full[sub] = f_sub
            return f_full

        detectors = {
            "zscore_6h": _det_moc0,
            "static_plus_logql": _det_static_plus_logql,
            "iforest_metric_only": lambda s: _iforest_flags(s, (3, 4)),
            "iforest_multimodal": lambda s: _iforest_flags(s, None),
        }
        nab_windows = target_windows
        if train_until is not None:
            split = float(train_until)
            nab_windows = [tw for tw in target_windows if tw.started_at >= split]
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
        "trials_per_scenario": {
            sc: sum(1 for tw in eligible_windows if tw.scenario == sc)
            for sc in sorted({tw.scenario for tw in eligible_windows})
        },
        "moni_nab_fit": (
            "in-sample: IsolationForest fit and scored on the same window" if train_until is None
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
    parser = argparse.ArgumentParser(description="Moni-ML pure IsolationForest evaluation suite")
    parser.add_argument("--self-check", action="store_true", help="Run deterministic non-GPU IsolationForest verification")
    parser.add_argument("--print-trial-plan", action="store_true", help="Print run_trials.sh unattended trial schedule")
    parser.add_argument("--nab-dir", type=Path, help="Path to cloned official NAB repository")
    parser.add_argument("--live", action="store_true", help="Evaluate live VM1 Prometheus + Loki + PostgreSQL data")
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL")
    parser.add_argument("--loki-url", default="", help="Loki base URL (defaults to LOKI_URL env or http://loki:3100)")
    parser.add_argument("--pg-dsn", default="", help="PostgreSQL DSN (read-only grafana_ro)")
    parser.add_argument("--hours", type=float, default=48.0, help="Lookback window in hours for --live")
    parser.add_argument("--start", help="Fixed window start (UTC ISO like 2026-12-19T09:00:00Z, or epoch)")
    parser.add_argument("--end", help="Fixed window end (UTC ISO or epoch); default now")
    parser.add_argument("--train-until", help="Walk-forward split (UTC ISO or epoch)")
    parser.add_argument("--out", type=Path, help="Also write the --live JSON report to this file")
    parser.add_argument(
        "--include-simulated",
        action="store_true",
        help="Include simulated gpu-sim trials (excluded by default)",
    )
    args = parser.parse_args(argv)

    if args.print_trial_plan:
        bash = shutil.which("bash") or "bash"
        return subprocess.call([bash, TRIAL_SCRIPT.as_posix(), "--plan"])

    if args.self_check:
        report = run_reference_suite()
        print(json.dumps(report, indent=2, ensure_ascii=False))
        assert report["moni_nab"]["iforest_multimodal"]["standard"] > report["moni_nab"]["iforest_metric_only"]["standard"]
        assert report["moni_nab"]["iforest_multimodal"]["standard"] > report["moni_nab"]["static_plus_logql"]["standard"]
        assert report["moni_nab"]["iforest_multimodal"]["standard"] > report["moni_nab"]["zscore_6h"]["standard"]
        assert report["lead_time"]["db-degrade"]["median_lead_s"] > 120.0
        assert report["quiet_48h_fp"]["by_detector"]["iforest_multimodal"]["fp_count"] == 0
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
