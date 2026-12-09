import importlib.util
import json
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]


def load_tool(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, ROOT / rel_path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


extract_baseline = load_tool("extract_baseline", "src/tools/extract_baseline.py")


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
