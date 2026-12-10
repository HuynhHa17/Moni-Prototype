import csv
import importlib.util
from pathlib import Path
import re
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]

eval_spec = importlib.util.spec_from_file_location("eval_benchmark", ROOT / "src/tools/eval_benchmark.py")
eval_bench = importlib.util.module_from_spec(eval_spec)
sys.modules[eval_spec.name] = eval_bench
eval_spec.loader.exec_module(eval_bench)

rto_spec = importlib.util.spec_from_file_location("backup_restore_bench", ROOT / "src/tools/backup_restore_bench.py")
rto_bench = importlib.util.module_from_spec(rto_spec)
sys.modules[rto_spec.name] = rto_bench
rto_spec.loader.exec_module(rto_bench)


class EvalBenchmarkTests(unittest.TestCase):
    def test_replay_20_trials_per_scenario_exports_csv_and_table(self):
        selected = list(eval_bench.SCENARIOS.values())
        records = eval_bench.run_replay_benchmark(selected, n=20)
        self.assertEqual(len(records), len(selected) * 20)

        summary = eval_bench.summarize(records)
        by_name = {row["scenario"]: row for row in summary}
        for name, row in by_name.items():
            with self.subTest(scenario=name):
                self.assertEqual(row["n"], 20)
                self.assertEqual(row["detection_rate_pct"], 100.0)
                self.assertEqual(row["within_limit_pct"], 100.0)
                self.assertEqual(row["root_accuracy_pct"], 100.0)
                self.assertEqual(row["impact_accuracy_pct"], 100.0)
                self.assertEqual(row["cards_accuracy_pct"], 100.0)
                self.assertLessEqual(row["detect_p95_s"], row["theoretical_limit_s"])

        # Multi-alert outage & ENG-01 chained scenarios must show exact 1-card consolidation
        for single_card_hybrid in ("vpn_tunnel_cut", "wan_slow", "db_outage", "payment_fault", "catalog_slow"):
            self.assertEqual(by_name[single_card_hybrid]["moni_msgs_per_incident"], 1.0)

        self.assertEqual(by_name["vm2_host_outage"]["moni_msgs_per_incident"], 1.0)
        self.assertEqual(by_name["vm2_host_outage"]["raw_am_msgs_per_incident"], 18.0)
        self.assertGreater(by_name["vm2_host_outage"]["noise_reduction_pct"], 90.0)

        self.assertEqual(by_name["db_outage"]["moni_msgs_per_incident"], 1.0)
        self.assertEqual(by_name["db_outage"]["raw_am_msgs_per_incident"], 8.0)

        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "results.csv"
            md_path = Path(tmp) / "summary.md"
            eval_bench.write_csv(records, csv_path)
            md_text = eval_bench.render_markdown_table(summary)
            md_path.write_text(md_text, encoding="utf-8")

            with csv_path.open("r", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), len(selected) * 20)
            self.assertIn("db_outage", md_text)
            self.assertIn("cpu_usage_anomaly", md_text)
            self.assertIn("http_latency_anomaly", md_text)
            self.assertIn("http_traffic_anomaly", md_text)
            self.assertIn("vpn_cut_with_cloud_down", md_text)

    def test_cpu_and_anomaly_windows_match_rule_persistence_and_demo_sh(self):
        # HostHighCpu requires rate[2m] > 85% + for: 3m (~5m), so limit & live wait must exceed 300s
        cpu_spec = eval_bench.SCENARIOS["host_high_cpu"]
        self.assertGreaterEqual(cpu_spec.theoretical_limit_s, 300.0)
        self.assertGreater(eval_bench._live_wait_timeout_s(cpu_spec), 360.0)

        # 6h z-score anomaly rules have 5m avg + for: 10m (~14-15m), so limit >= 900s and live wait > 1000s
        for anom_key in ("cpu_usage_anomaly", "http_latency_anomaly", "http_traffic_anomaly"):
            spec = eval_bench.SCENARIOS[anom_key]
            self.assertGreaterEqual(spec.theoretical_limit_s, 900.0)
            self.assertGreater(eval_bench._live_wait_timeout_s(spec), 1000.0)

        # Verify demo.sh implements every live scenario alias, ttl_s=900 refresh loop, 6m CPU, 20m anomaly, and [ETA]
        demo_sh = (ROOT / "demo.sh").read_text(encoding="utf-8")
        for pattern in (
            r"cpu-high\|host_high_cpu",
            r"cpu-load\.sh -d 360",
            r"cpu-anomaly\|cpu_usage_anomaly",
            r"cpu-load\.sh -p 50 -d 1200",
            r"catalog-slow\|catalog_slow\|latency-high\|http_latency_anomaly",
            r'"latency_ms": 650, "ttl_s": 900',
            r"sleep 600",
            r"wan-slow\|wan_slow",
            r"tc qdisc add dev tailscale0 root netem delay 300ms",
            r"tc qdisc del dev tailscale0 root",
            r"payment-fault\|payment_fault",
            r"traffic-drop\|http_traffic_anomaly",
            r"stop traffic-gen",
            r"start traffic-gen",
            r"print_eta ",
        ):
            self.assertRegex(demo_sh, re.compile(pattern), f"Missing pattern {pattern!r} in demo.sh")

    def test_backup_restore_dry_run_records_rto_and_parity(self):
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(tmp) / "rto.csv"
            res = rto_bench.run_dry_run(readyz_check=lambda: 200)
            rto_bench.write_rto_csv(res, csv_path)
            self.assertEqual(res.row_parity_ok, 1)
            self.assertEqual(res.readyz_status, 200)
            self.assertGreater(res.rto_seconds, 0.0)
            with csv_path.open("r", encoding="utf-8") as f:
                rows = list(csv.DictReader(f))
            self.assertEqual(len(rows), 1)


if __name__ == "__main__":
    unittest.main()
