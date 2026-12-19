"""Command-line interface for Moni-ML research evaluation suite (NAB, Moni-NAB, Lead-time, FP, ETA).

Usage examples:
  python3 src/ml/eval/cli.py --self-check
  python3 src/ml/eval/cli.py --nab-dir /path/to/NAB
  python3 src/ml/eval/cli.py --live --prom-url http://127.0.0.1:9090 --pg-dsn postgresql://...
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
import time
import urllib.parse
import urllib.request
import numpy as np

ML_ROOT = Path(__file__).resolve().parents[1]
if str(ML_ROOT) not in sys.path:
    sys.path.insert(0, str(ML_ROOT))

from eval.false_positives import evaluate_quiet_episodes  # noqa: E402
from eval.lead_time import EpisodeRecord, SCENARIO_ALERT_PAIRS, measure_trial_from_episodes, summarize_lead_times  # noqa: E402
from eval.moni_nab import LabSeries, TestWindow, evaluate_moni_nab  # noqa: E402
from eval.run_nab import _parse_iso_ts, evaluate_nab_directory, run_reference_suite  # noqa: E402
from models.baseline import ZScore6hDetector  # noqa: E402
from models.forecaster import FourierSeasonalModel  # noqa: E402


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


def run_live_evaluation(prom_url: str, pg_dsn: str = "", hours: float = 48.0) -> dict:
    """Evaluate Moni-NAB, lead-time and quiet-period FP/24h directly against VM1 Postgres & Prometheus."""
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
                t_st = float(st)
                episodes.append(EpisodeRecord(str(alertname), t_st, str(host), str(svc)))
                episodes_by_rule.setdefault(str(alertname), []).append(t_st)

    # Determine earliest timestamp where Prometheus actually scraped job="ml" == 1
    # so historical test_windows recorded before moni-ml was deployed/wired do not pollute lead-time.
    first_ml_scrape_ts: float | None = None
    for _, ts_up, ys_up in _fetch_prom_range(prom_url, 'max(up{job="ml"})', start_s, now, step_s=30):
        live_pts = ts_up[ys_up >= 1.0]
        if len(live_pts):
            t_min = float(live_pts[0])
            if first_ml_scrape_ts is None or t_min < first_ml_scrape_ts:
                first_ml_scrape_ts = t_min

    # 1. Lead-time across recorded trials (excluding trials that ended before job="ml" was ever scraped)
    eligible_windows: list[TestWindow] = []
    pre_ml_trials_excluded = 0
    for tw in test_windows:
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

    # 3. Moni-NAB on host CPU series from Prometheus
    corpus: list[LabSeries] = []
    for metric, ts, ys in _fetch_prom_range(prom_url, "node:cpu_usage_ratio:rate2m", start_s, now, step_s=60):
        host = metric.get("host", "")
        if host:
            corpus.append(LabSeries(key=f"host_cpu:{host}", timestamps=ts, values=ys))

    nab_out = {}
    if corpus:
        z6 = ZScore6hDetector()

        def _det_fourier(s: LabSeries):
            mask = np.ones(len(s.timestamps), dtype=bool)
            for lo, hi in excluded_ranges:
                mask &= ~((s.timestamps >= lo) & (s.timestamps <= hi))
            fm = FourierSeasonalModel()
            fm.fit(s.timestamps, s.values, clean_mask=mask)
            return fm.score_series(s.timestamps, s.values)[3]

        scores = evaluate_moni_nab(
            corpus,
            test_windows,
            {
                "zscore_6h": lambda s: z6.score_series(s.timestamps, s.values)[1],
                "fourier_seasonal": _det_fourier,
            },
        )
        nab_out = {
            det: {p: r.normalized_score for p, r in profs.items()}
            for det, profs in scores.items()
        }

    return {
        "hours_evaluated": hours,
        "test_windows_found": len(test_windows),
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
    parser.add_argument("--self-check", action="store_true", help="Run deterministic benchmark verification")
    parser.add_argument("--nab-dir", type=Path, help="Path to cloned official NAB repository")
    parser.add_argument("--live", action="store_true", help="Evaluate live VM1 Prometheus + PostgreSQL data")
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090", help="Prometheus base URL")
    parser.add_argument("--pg-dsn", default="", help="PostgreSQL DSN (read-only grafana_ro)")
    parser.add_argument("--hours", type=float, default=48.0, help="Lookback window in hours for --live")
    args = parser.parse_args(argv)

    if args.self_check:
        report = run_reference_suite()
        print(json.dumps(report, indent=2, ensure_ascii=False))
        # Verify Moni-ML outperforms Mốc 0 across all benchmark dimensions
        assert report["moni_nab"]["fourier_seasonal"]["standard"] > report["moni_nab"]["zscore_6h"]["standard"]
        assert report["lead_time"]["gpu-overheat"]["median_lead_s"] > 180.0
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
        import os
        if not args.pg_dsn and not os.environ.get("MONI_ML_PG_HOST") and not os.environ.get("MONI_ML_PG_DSN"):
            parser.error("--live requires --pg-dsn or MONI_ML_PG_HOST environment variables")
        print(json.dumps(run_live_evaluation(args.prom_url, args.pg_dsn, args.hours), indent=2, ensure_ascii=False))
        return 0

    parser.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
