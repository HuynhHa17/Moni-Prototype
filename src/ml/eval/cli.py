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
from models.baseline import ZScore6hDetector  # noqa: E402
from models.forecaster import FourierConfig, FourierSeasonalModel  # noqa: E402
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest  # noqa: E402
from storage.ring_store import RingStore  # noqa: E402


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
) -> dict:
    """Evaluate Moni-NAB (Mốc 0 vs Bước 1 vs Bước 2), lead-time & quiet FP/24h on live lab data."""
    from collectors.pg_mask import PgMaskReader

    now = time.time()
    start_s = now - hours * 3600.0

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
                ORDER BY started_at
                """,
                (start_s,),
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
                WHERE starts_at >= to_timestamp(%s)
                ORDER BY starts_at
                """,
                (start_s,),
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
    lead_summary = summarize_lead_times(trials)

    # 2. Quiet-period false positives per 24h
    quiet_report = evaluate_quiet_episodes(start_s, now, episodes_by_rule, excluded_ranges)

    # 3. Moni-NAB across all 3 hosts (VM1, VM2, EC2): Mốc 0 vs Bước 1 (Metric) vs Bước 2 (Metric + Loki)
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

    # Pull Loki log error/total counts per host if Loki URL is available
    host_log_err: dict[str, dict[float, float]] = {}
    host_log_tot: dict[str, dict[float, float]] = {}
    eff_loki = loki_url or os.environ.get("LOKI_URL", "http://loki:3100")
    if eff_loki:
        try:
            lc = LokiClient(eff_loki, max_backfill_s=hours * 3600.0)
            tmp_store = RingStore(":memory:", retention_s=hours * 3600.0)
            lc.sync_incremental(tmp_store, now=now, queries=STEP2_LOKI_QUERIES)
            for s in tmp_store.load_by_kind("log_error"):
                h = s.labels.get("host", "")
                b = host_log_err.setdefault(h, {})
                for t, v in zip(s.timestamps, s.values):
                    b[float(t)] = b.get(float(t), 0.0) + float(v)
            for s in tmp_store.load_by_kind("log_total"):
                h = s.labels.get("host", "")
                b = host_log_tot.setdefault(h, {})
                for t, v in zip(s.timestamps, s.values):
                    b[float(t)] = b.get(float(t), 0.0) + float(v)
            tmp_store.close()
        except Exception:
            pass

    nab_out = {}
    if corpus:
        z6 = ZScore6hDetector()

        def _clean_mask_for(ts_arr: np.ndarray) -> np.ndarray:
            mask = np.ones(len(ts_arr), dtype=bool)
            for lo, hi in excluded_ranges:
                mask &= ~((ts_arr >= lo) & (ts_arr <= hi))
            return mask

        def _det_step1(s: LabSeries) -> np.ndarray:
            mask = _clean_mask_for(s.timestamps)
            fm = FourierSeasonalModel(FourierConfig(min_ready_span_s=3600.0, min_train_samples=60))
            fm.fit(s.timestamps, s.values, clean_mask=mask)
            return fm.score_series(s.timestamps, s.values)[3]

        def _det_step2(s: LabSeries) -> np.ndarray:
            host = s.key.split(":", 1)[-1]
            f1 = _det_step1(s)
            ts_grid = np.floor(s.timestamps / 60.0) * 60.0
            err_map = host_log_err.get(host, {})
            tot_map = host_log_tot.get(host, {})
            if not err_map and not tot_map:
                return f1
            err_arr = np.asarray([err_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            tot_arr = np.asarray([tot_map.get(float(t), 0.0) for t in ts_grid], dtype=np.float64)
            mem_pair = mem_by_host.get(host)
            mem_arr = np.interp(s.timestamps, mem_pair[0], mem_pair[1]) if mem_pair else np.zeros_like(s.values)
            mask = _clean_mask_for(s.timestamps)
            mm = MultimodalIsolationForest(MultimodalConfig())
            mm.fit(s.timestamps, err_arr, tot_arr, s.values, mem_arr, clean_mask=mask)
            _, _, _, _, f_mm = mm.score_series(s.timestamps, err_arr, tot_arr, s.values, mem_arr)
            return f1 | f_mm

        scores = evaluate_moni_nab(
            corpus,
            non_sim_windows,
            {
                "zscore_6h": lambda s: z6.score_series(s.timestamps, s.values)[1],
                "step1_metric_only": _det_step1,
                "step2_metric_plus_loki": _det_step2,
            },
        )
        nab_out = {
            det: {p: r.normalized_score for p, r in profs.items()}
            for det, profs in scores.items()
        }

    return {
        "hours_evaluated": hours,
        "hosts_evaluated": sorted(cpu_by_host.keys()),
        "loki_hosts_connected": sorted(host_log_tot.keys()),
        "test_windows_found": len(test_windows),
        "simulated_trials_excluded": simulated_trials_excluded,
        "pre_ml_trials_excluded": pre_ml_trials_excluded,
        "lead_time": lead_summary,
        "quiet_fp": {
            "quiet_hours": quiet_report.quiet_hours,
            "total_fp": quiet_report.total_fp,
            "fp_per_24h": quiet_report.fp_per_24h,
            "by_detector": quiet_report.by_detector,
        },
        "moni_nab": nab_out,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Moni-ML evaluation & NAB benchmark suite")
    parser.add_argument("--self-check", action="store_true", help="Run deterministic non-GPU benchmark verification")
    parser.add_argument("--nab-dir", type=Path, help="Path to cloned official NAB repository")
    parser.add_argument("--live", action="store_true", help="Evaluate live VM1 Prometheus + Loki + PostgreSQL data")
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL")
    parser.add_argument("--loki-url", default="", help="Loki base URL (defaults to LOKI_URL env or http://loki:3100)")
    parser.add_argument("--pg-dsn", default="", help="PostgreSQL DSN (read-only grafana_ro)")
    parser.add_argument("--hours", type=float, default=48.0, help="Lookback window in hours for --live")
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
        print(
            json.dumps(
                run_live_evaluation(
                    args.prom_url,
                    args.pg_dsn,
                    args.hours,
                    loki_url=args.loki_url,
                    include_simulated=args.include_simulated,
                ),
                indent=2,
                ensure_ascii=False,
            )
        )
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
