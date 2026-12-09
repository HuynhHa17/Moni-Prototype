import importlib.util
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


def load_tool(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


nab_eval = load_tool("nab_eval", "src/tools/nab_eval.py")
extract_baseline = load_tool("extract_baseline", "src/tools/extract_baseline.py")


class NabEvalTests(unittest.TestCase):
    def test_time_based_cold_start_holds_across_5m_and_15s_sampling(self):
        """A 2-hour history (< 3h min_baseline_s) must never fire even on 15s dense samples;
        a 4-hour history (>= 3h) must fire at the same wall-clock anomaly onset on both 15s and 5m series.
        """
        params = nab_eval.DetectorParams(for_duration_s=600.0)
        t0 = 1700000000.0

        # Case 1: Only 2.2 hours of 15s data (528 samples) before spike -> still in cold start (< 3h)
        short_15s = []
        for idx in range(int(2.5 * 3600) // 15):
            ts = t0 + idx * 15.0
            val = 20.0 if idx < (int(2.1 * 3600) // 15) else 65.0
            short_15s.append((ts, val))
        self.assertEqual(nab_eval.run_zscore_detector(short_15s, kind="cpu", params=params), [])

        # Case 2: 5 hours of calm baseline (20% CPU) + 25m sub-85% anomaly jump (62% CPU)
        # Compare 5-minute NAB cadence vs 15-second Prometheus cadence:
        fires_per_step = {}
        for step in (15.0, 300.0):
            pts = []
            spike_start = t0 + 5 * 3600.0
            total = int((5.5 * 3600.0) // step)
            for idx in range(total):
                ts = t0 + idx * step
                val = 20.0 + ((idx % 3) - 1) * 0.5 if ts < spike_start else 62.0
                pts.append((ts, val))
            fires = nab_eval.run_zscore_detector(pts, kind="cpu", params=params)
            self.assertTrue(fires, f"Expected z-score detection for step={step}s")
            fires_per_step[step] = fires[0] - spike_start
            # Static 85% detector completely misses a 20% -> 62% anomaly!
            self.assertEqual(nab_eval.run_static_detector(pts, kind="cpu", params=params), [])

        # Both sampling rates detect right around the 10-minute (`for: 600s`) persistence mark
        self.assertAlmostEqual(fires_per_step[15.0], 600.0, delta=120.0)
        self.assertAlmostEqual(fires_per_step[300.0], 600.0, delta=300.0)

    def test_directory_evaluation_scores_precision_recall_and_lag_without_committed_data(self):
        with tempfile.TemporaryDirectory() as tmp:
            nab_dir = Path(tmp)
            key = "realAWSCloudwatch/ec2_cpu_utilization_24ae8d.csv"
            csv_path = nab_dir / "data" / key
            csv_path.parent.mkdir(parents=True, exist_ok=True)

            # Build 8 hours of 5-minute CSV data: normal 22%, anomaly 22% -> 68% at hour 6..6.5
            base = 1700000000
            anomaly_start = base + 6 * 3600
            anomaly_end = anomaly_start + 1800
            rows = ["timestamp,value"]
            for step_idx in range(96):
                ts = base + step_idx * 300
                iso = nab_eval.datetime.fromtimestamp(ts, tz=nab_eval.timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                val = 68.0 if anomaly_start <= ts <= anomaly_end else 22.0 + (step_idx % 2) * 0.4
                rows.append(f"{iso},{val}")
            csv_path.write_text("\n".join(rows) + "\n", encoding="utf-8")

            w_start = nab_eval.datetime.fromtimestamp(anomaly_start - 300, tz=nab_eval.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.000000")
            w_end = nab_eval.datetime.fromtimestamp(anomaly_end + 600, tz=nab_eval.timezone.utc).strftime("%Y-%m-%d %H:%M:%S.000000")
            labels_path = nab_dir / "labels/combined_windows.json"
            labels_path.parent.mkdir(parents=True, exist_ok=True)
            labels_path.write_text(json.dumps({key: [[w_start, w_end]]}), encoding="utf-8")

            summaries = nab_eval.evaluate_nab_directory(nab_dir, series_keys=(key,))
            by_name = {s.detector: s for s in summaries}
            self.assertEqual(by_name["moni_zscore_6h"].recall, 1.0)
            self.assertEqual(by_name["moni_zscore_6h"].precision, 1.0)
            self.assertEqual(by_name["static_threshold"].recall, 0.0)


class BaselineExtractorTests(unittest.TestCase):
    def test_extract_baseline_summarizes_percentiles_and_verifies_zero_false_alerts(self):
        class FakeHTTPResp:
            def __init__(self, body: dict):
                self._raw = json.dumps(body).encode("utf-8")

            def __enter__(self):
                return self

            def __exit__(self, exc_type, exc, tb):
                return False

            def read(self) -> bytes:
                return self._raw

        def fake_open(url: str, timeout: int = 20):
            if "ALERTS" in url:
                return FakeHTTPResp({"status": "success", "data": {"result": []}})
            return FakeHTTPResp({
                "status": "success",
                "data": {
                    "result": [{
                        "metric": {"host": "workload-vm2"},
                        "values": [[1700000000 + i * 60, str(12.0 + (i % 10))] for i in range(60)],
                    }]
                },
            })

        vals = extract_baseline.query_range_values(
            "http://127.0.0.1:9090", extract_baseline.SIGNALS[0].promql, 1700000000, 1700003600, urlopen=fake_open
        )
        self.assertEqual(len(vals), 60)
        row = extract_baseline.summarize_samples(extract_baseline.SIGNALS[0], vals)
        self.assertEqual(row.samples, 60)
        self.assertGreaterEqual(row.p99_val, row.p50_val)

        cnt, names = extract_baseline.count_false_alerts_in_window(
            "http://127.0.0.1:9090", 1700000000, 1700003600, urlopen=fake_open
        )
        self.assertEqual(cnt, 0)
        self.assertEqual(names, [])
        md = extract_baseline.render_baseline_markdown(
            [row],
            start_iso="2026-12-09T00:00:00Z",
            end_iso="2026-12-11T00:00:00Z",
            hours=48.0,
            false_alert_samples=cnt,
            false_alert_names=names,
        )
        self.assertIn("0 cảnh báo nào nổ", md)


if __name__ == "__main__":
    unittest.main()
