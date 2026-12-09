import csv
import csv
import importlib.util
from pathlib import Path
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
                self.assertLessEqual(row["detect_p95_s"], row["theoretical_limit_s"])

        # Multi-alert outage scenarios must show significant noise reduction vs raw Alertmanager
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
            self.assertIn("vpn_cut_with_cloud_down", md_text)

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
