import importlib.util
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


eb = load_tool("extract_baseline", "src/tools/extract_baseline.py")
T0 = 1700000000


class FakeResp:
    def __init__(self, body: dict):
        self._raw = json.dumps(body).encode("utf-8")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self) -> bytes:
        return self._raw


def fake_prom(alert_series=None, value_series=None):
    def opener(url: str, timeout: int = 30):
        if "ALERTS" in url:
            return FakeResp({"status": "success", "data": {"result": alert_series or []}})
        return FakeResp({"status": "success", "data": {"result": value_series or []}})
    return opener


def firing(name: str, minutes: range, **labels):
    return {"metric": {"alertname": name, "alertstate": "firing", **labels},
            "values": [[T0 + m * 60, "1"] for m in minutes]}


def parsed(raw):
    return [(r["metric"], [(float(ts), float(v)) for ts, v in r["values"]]) for r in raw]


class BaselineExtractorTests(unittest.TestCase):
    def test_no_http_signal_reads_workload_vm2(self):
        for spec in eb.SIGNALS:
            if spec.signal_id.startswith(("http_", "z_http")):
                self.assertNotIn("workload-vm2", spec.promql, spec.signal_id)
                self.assertIn("by (role)", spec.promql, spec.signal_id)

    def test_alert_firing_30_minutes_is_one_episode(self):
        series = [firing("HostHighCpu", range(30), host="workload-vm2")]
        [ep] = eb.count_alert_episodes(parsed(series), 60)
        self.assertEqual((ep.alertname, ep.episodes, ep.total_minutes, ep.longest_minutes),
                         ("HostHighCpu", 1, 30.0, 30.0))

    def test_gap_splits_episodes_and_label_sets_count_separately(self):
        series = [firing("HostHighCpu", list(range(5)) + list(range(20, 23)), host="a"),
                  firing("HostHighCpu", range(4), host="b")]
        [ep] = eb.count_alert_episodes(parsed(series), 60)
        self.assertEqual((ep.episodes, ep.total_minutes, ep.longest_minutes), (3, 12.0, 5.0))

    def test_for_is_read_from_the_rule_files(self):
        rules = eb.load_rule_params()
        self.assertEqual(rules["HostHighMemory"]["for"], "3m")
        self.assertEqual(rules["WorkloadDatabaseDown"]["for"], "1m")
        self.assertIn("pg_up", rules["WorkloadDatabaseDown"]["expr"])

    def test_exclude_drops_samples_and_alerts_inside_the_window(self):
        window = eb.parse_exclude("2023-11-14T22:13:20Z/2023-11-14T22:23:20Z")  # T0 .. T0+600
        values = [{"metric": {"host": "workload-vm2"},
                   "values": [[T0 + i * 60, str(90 if i <= 10 else 10)] for i in range(60)]}]
        alerts = [firing("HostHighCpu", range(0, 10), host="workload-vm2")]
        rows, columns, episodes = eb.collect("http://prom", T0, T0 + 3600, 60, [window],
                                             urlopen=fake_prom(alerts, values))
        cpu = next(r for r in rows if r.signal_id == "cpu_pct")
        self.assertEqual(cpu.samples, 49)
        self.assertEqual(cpu.max_val, 10.0)
        self.assertEqual(episodes, [])
        self.assertIn("cpu_pct[host=workload-vm2]", columns)

    def test_missing_signal_is_na_not_zero(self):
        rows, _, _ = eb.collect("http://prom", T0, T0 + 3600, 60, [], urlopen=fake_prom())
        md = eb.render_markdown(rows, [], eb.load_rule_params(), start_iso="a", end_iso="b", hours=1.0, exclude=[])
        self.assertTrue(all(r.p50_val is None for r in rows))
        self.assertIn("| NA |", md)
        self.assertIn("< 24 giờ", md)

    def test_zscore_rows_count_minutes_above_three(self):
        values = [{"metric": {"role": "catalog"}, "values": [[T0 + i * 60, str(4.0 if i < 7 else 0.5)] for i in range(30)]}]
        rows, _, _ = eb.collect("http://prom", T0, T0 + 1800, 60, [], urlopen=fake_prom(None, values))
        z = next(r for r in rows if r.signal_id == "z_http_rps")
        self.assertEqual(z.minutes_above, 7.0)

    def test_raw_csv_has_one_column_per_series(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "raw.csv"
            eb.write_raw_csv({"a[x=1]": {T0: 1.0}, "b[x=2]": {T0 + 60: 2.0}}, path)
            lines = path.read_text(encoding="utf-8").splitlines()
        self.assertEqual(lines[0], "timestamp_iso,a[x=1],b[x=2]")
        self.assertEqual(len(lines), 3)


class TestWindowsFromDatabaseTests(unittest.TestCase):
    """E1: baseline drops the recorded trial windows; a DB failure stops the run."""

    def setUp(self):
        import tempfile
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.env = Path(tmp.name) / ".env"
        self.env.write_text("POSTGRES_USER=moni\nPOSTGRES_DB=moni_history\n", encoding="utf-8")

    def test_windows_come_from_the_view(self):
        seen = []

        def run(cmd, sql):
            seen.append((cmd, sql))
            return "[[100.0, 200.5], [300, 400]]\n"
        windows = eb.load_test_windows(0, 1000, self.env, run=run)
        self.assertEqual(windows, [(100.0, 200.5), (300.0, 400.0)])
        cmd, sql = seen[0]
        self.assertIn("test_window_ranges", sql)          # SQL on stdin, not argv
        self.assertFalse(any("test_window_ranges" in part for part in cmd))
        self.assertTrue(any('PGPASSWORD="$POSTGRES_PASSWORD" exec psql -w' in part for part in cmd))

    def test_database_failure_is_an_error_not_zero_windows(self):
        def run(cmd, sql):
            raise OSError("docker missing")
        with self.assertRaises(eb.WindowsError):
            eb.load_test_windows(0, 1000, self.env, run=run)


if __name__ == "__main__":
    unittest.main()
