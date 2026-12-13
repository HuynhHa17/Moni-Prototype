import csv
import importlib.util
from pathlib import Path
import re
import sys
import tempfile
import contextlib
import io
import subprocess
import unittest
from unittest import mock

ROOT = Path(__file__).resolve().parents[1]

eval_spec = importlib.util.spec_from_file_location("eval_benchmark", ROOT / "src/tools/eval_benchmark.py")
eval_bench = importlib.util.module_from_spec(eval_spec)
sys.modules[eval_spec.name] = eval_bench
eval_spec.loader.exec_module(eval_bench)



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

        # Multi-alert outages must show exact 1-card consolidation
        for single_card in ("vpn_tunnel_cut", "db_outage", "caddy_down"):
            self.assertEqual(by_name[single_card]["moni_msgs_per_incident"], 1.0)

        self.assertEqual(by_name["vm2_host_outage"]["moni_msgs_per_incident"], 1.0)
        self.assertEqual(by_name["vm2_host_outage"]["raw_alerts_per_incident"], 6.0)
        self.assertGreater(by_name["vm2_host_outage"]["noise_reduction_pct"], 80.0)  # (6 - 1) / 6

        self.assertEqual(by_name["db_outage"]["moni_msgs_per_incident"], 1.0)
        self.assertEqual(by_name["db_outage"]["raw_alerts_per_incident"], 2.0)
        self.assertIn("replay (mô phỏng, không phải số đo lab)", eval_bench.render_markdown_table(summary))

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
            self.assertIn("gpu_lost", md_text)

    def test_caddy_down_is_one_card_rooted_at_cloud_ingress(self):
        """L10: caddy-down is a benchmark scenario; its replay yields 1 card at cloud-ingress."""
        spec = eval_bench.SCENARIOS["caddy_down"]
        self.assertEqual(spec.expected_roots, ("cloud-ingress",))
        self.assertEqual(spec.expected_impacted, ())
        self.assertEqual(spec.expected_cards, 1)
        self.assertIn("demo.sh caddy-down", spec.driver)
        row = eval_bench.summarize(eval_bench.run_replay_benchmark([spec], n=3))[0]
        self.assertEqual(row["root_accuracy_pct"], 100.0)
        self.assertEqual(row["impact_accuracy_pct"], 100.0)
        self.assertEqual(row["cards_accuracy_pct"], 100.0)

    def test_cpu_and_anomaly_windows_match_rule_persistence_and_demo_sh(self):
        # HostHighCpu requires rate[2m] > 85% + for: 3m (~5m), so limit & live wait must exceed 300s
        cpu_spec = eval_bench.SCENARIOS["host_high_cpu"]
        self.assertGreaterEqual(cpu_spec.theoretical_limit_s, 300.0)
        self.assertGreater(eval_bench._live_wait_timeout_s(cpu_spec), 360.0)

        # 6h z-score anomaly rules have 5m avg + for: 10m (~14-15m), so limit >= 900s and live wait > 1000s
        for anom_key in ("cpu_usage_anomaly",):
            spec = eval_bench.SCENARIOS[anom_key]
            self.assertGreaterEqual(spec.theoretical_limit_s, 900.0)
            self.assertGreater(eval_bench._live_wait_timeout_s(spec), 1000.0)

        # Verify demo.sh implements every live scenario alias, 6m CPU, 20m anomaly, and [ETA]
        demo_sh = (ROOT / "demo.sh").read_text(encoding="utf-8")
        for pattern in (
            r"cpu-high\|host_high_cpu",
            r"cpu-load\.sh -d 360",
            r"cpu-anomaly\|cpu_usage_anomaly",
            r"cpu-load\.sh -p 50 -d 1200",
            r"caddy-down\|caddy_down",
            r"gpu-lost\|gpu_lost",
            r"print_eta ",
        ):
            self.assertRegex(demo_sh, re.compile(pattern), f"Missing pattern {pattern!r} in demo.sh")


T0 = 1_765_000_000.0


class FakeDb:
    """Engine history as the live runner reads it; every answer is test data."""

    def __init__(self, incidents=None, received=None, sent=None, counts=None, fail=False, open_count=0):
        self.incidents = incidents if incidents is not None else []
        self.received, self.sent = received, sent
        self.counts = counts or {"sent": 0, "edited": 0, "raw": 0}
        self.fail = fail
        self.open_count = open_count
        self.windows = {}
        self.queried_since = []

    def _check(self):
        if self.fail:
            raise eval_bench.MeasureError("psql lỗi: CalledProcessError")

    def open_window(self, run_id, scenario, trial, started_at):
        self.windows[1] = [run_id, scenario, trial, started_at, None]
        return 1

    def close_window(self, window_id, ended_at):
        self.windows[window_id][4] = ended_at

    def trial_incidents(self, since):
        self._check()
        self.queried_since.append(since)
        # The real query filters on created_at / first_received_at >= since.
        return [i for i in self.incidents if i["_created"] >= since or i.get("_episode_after", 0) >= since]

    def first_received(self, alertname, since):
        self._check()
        return self.received

    def first_card_sent(self, ids, since):
        self._check()
        return self.sent

    def message_counts(self, since, until):
        self._check()
        return self.counts

    def open_incident_count(self):
        return self.open_count


class FakeDeps:
    def __init__(self, db, alert_after=60.0, firing=None):
        self.db = db
        self.t = T0
        self.alert_after = alert_after
        self.firing = firing or (lambda t: ["Watchdog"])
        self.demo_calls = []

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += seconds

    def demo(self, scenario, action):
        self.demo_calls.append(action)

    def wait_metric(self, expr, timeout_s):
        return self.t

    def wait_alert(self, alertname, timeout_s):
        self.t += self.alert_after
        return self.t

    def firing_alertnames(self):
        return self.firing(self.t)


class Args:
    ec2_ssh = "ubuntu@cloud-workload"
    cooldown = 300.0


def db_incident(created, status="resolved", root="workload-db", impacted=()):
    return {"id": int(created), "root": root, "br": {"impacted": list(impacted)}, "status": status,
            "joined_existing": False, "_created": created,
            "recovering_since": eval_bench._iso_from_epoch(created + 300),
            "resolved_at": eval_bench._iso_from_epoch(created + 1200)}


class LiveTrialMeasuresTests(unittest.TestCase):
    """C3: the live runner reports what the lab did, never what was expected."""

    SPEC = eval_bench.SCENARIOS["db_outage"]

    def run_trial(self, db, **kw):
        deps = FakeDeps(db, **kw)
        return eval_bench.run_live_trial(self.SPEC, 1, Args(), deps, run_id="t"), deps

    def test_database_error_gives_error_not_the_expected_value(self):
        rec, _ = self.run_trial(FakeDb(fail=True))
        self.assertEqual(rec.measure_error, 1)
        self.assertEqual(rec.observed_root, "ERROR")
        self.assertEqual(rec.observed_cards, "ERROR")
        self.assertEqual((rec.root_correct, rec.impact_correct, rec.cards_correct), ("", "", ""))
        self.assertEqual(rec.moni_msgs_sent, "ERROR")
        summary = eval_bench.summarize([rec])[0]
        self.assertEqual(summary["measure_errors"], 1)
        self.assertEqual(summary["root_correct"], 0)
        self.assertEqual(summary["root_accuracy_pct"], "")

    def test_incident_open_before_t0_is_not_counted(self):
        old = db_incident(T0 - 3600, status="open", root="gpu-0", impacted=())
        new = db_incident(T0 + 30)
        rec, _ = self.run_trial(FakeDb(incidents=[old, new]))
        self.assertEqual(rec.observed_root, "workload-db")
        self.assertEqual(rec.observed_cards, 1)
        self.assertEqual(rec.root_correct, 1)

    def test_card_sent_comes_from_notification_log_not_alert_time(self):
        received = eval_bench._iso_from_epoch(T0 + 62)
        sent = eval_bench._iso_from_epoch(T0 + 75)
        rec, _ = self.run_trial(FakeDb(incidents=[db_incident(T0 + 30)], received=received, sent=sent))
        self.assertNotEqual(rec.card_sent_at_iso, rec.alert_fired_at_iso)
        self.assertEqual(rec.card_sent_at_iso, sent)
        self.assertEqual(rec.detect_latency_s, 60.0)
        self.assertEqual(rec.fired_to_received_s, 2.0)
        self.assertEqual(rec.received_to_sent_s, 13.0)
        self.assertEqual(rec.t0_to_sent_s, 75.0)
        self.assertEqual(rec.mttr_s, 330.0)     # recovering_since = created + 300
        self.assertEqual(rec.close_s, 1230.0)

    def test_message_counts_come_from_the_database(self):
        db = FakeDb(incidents=[db_incident(T0 + 30)], counts={"sent": 2, "edited": 5, "raw": 7})
        rec, _ = self.run_trial(db)
        self.assertEqual((rec.moni_msgs_sent, rec.moni_msgs_edited, rec.raw_alerts), (2, 5, 7))
        summary = eval_bench.summarize([rec])[0]
        self.assertEqual((summary["moni_msgs_sent_total"], summary["raw_alerts_total"]), (2, 7))

    def test_window_is_closed_even_when_the_trial_is_interrupted(self):
        db = FakeDb(incidents=[db_incident(T0 + 30)])
        deps = FakeDeps(db)

        def boom(scenario, action):
            if action == "start":
                raise KeyboardInterrupt
        deps.demo = boom
        with self.assertRaises(KeyboardInterrupt):
            eval_bench.run_live_trial(self.SPEC, 1, Args(), deps, run_id="t")
        self.assertIsNotNone(db.windows[1][4])


class CooldownTests(unittest.TestCase):
    def test_waits_while_an_alert_other_than_watchdog_fires(self):
        deps = FakeDeps(FakeDb(), firing=lambda t: ["Watchdog", "CpuUsageAnomaly"] if t < T0 + 600 else ["Watchdog"])
        self.assertEqual(eval_bench.wait_cooldown(deps, 300.0), 0)
        self.assertGreaterEqual(deps.t, T0 + 600)

    def test_minimum_rest_even_when_clean(self):
        deps = FakeDeps(FakeDb())
        eval_bench.wait_cooldown(deps, 300.0)
        self.assertGreaterEqual(deps.t, T0 + 300)

    def test_next_trial_waits_past_previous_resolved_plus_recovery_hold(self):
        """ENG-10: a repeat of the same scenario inside the hold would be grouped as a flap."""
        from unittest import mock
        deps = FakeDeps(FakeDb())
        with mock.patch.dict(eval_bench.os.environ, {"MONI_RECOVERY_HOLD": "900"}):
            self.assertEqual(eval_bench.wait_cooldown(deps, 300.0, prev_resolved=T0 + 100), 0)
        self.assertGreaterEqual(deps.t, T0 + 100 + 900 + 30)

    def test_gives_up_after_45_minutes_and_marks_dirty_start(self):
        deps = FakeDeps(FakeDb(open_count=1))
        self.assertEqual(eval_bench.wait_cooldown(deps, 300.0), 1)
        self.assertGreaterEqual(deps.t, T0 + 45 * 60)


class LiveDbPsqlTests(unittest.TestCase):
    """FIX-PSQL: _psql sends SQL on stdin and takes the password inside the container."""

    def test_sql_goes_through_stdin_with_container_password(self):
        from unittest import mock
        seen = {}

        def fake_run(cmd, **kw):
            seen["cmd"], seen["kw"] = cmd, kw
            return mock.Mock(stdout="1\n")
        db = eval_bench.LiveDb(ROOT / "does-not-exist.env")
        with mock.patch.object(eval_bench.subprocess, "run", side_effect=fake_run):
            self.assertEqual(db._psql("SELECT 1"), "1")
        self.assertEqual(seen["kw"].get("input"), "SELECT 1")
        self.assertNotIn("SELECT 1", seen["cmd"])
        i = seen["cmd"].index("sh")
        self.assertEqual(seen["cmd"][i + 1], "-c")
        self.assertIn('PGPASSWORD="$POSTGRES_PASSWORD" exec psql -w', seen["cmd"][i + 2])
        self.assertIn("PGCONNECT_TIMEOUT=5", seen["cmd"])


class LiveRunSurvivesTests(unittest.TestCase):
    """L25, lab 13/12 01:49: the overnight run stopped after disk_almost_full #1 and left
    nothing: no CSV (written only at the end), no traceback on the (cleared) tmux screen."""

    SPEC = eval_bench.SCENARIOS["db_outage"]

    def deps(self):
        return FakeDeps(FakeDb(incidents=[db_incident(T0 + 30)]))

    def test_each_trial_is_handed_over_as_soon_as_it_ends(self):
        seen = []
        deps = self.deps()
        calls = {"n": 0}

        def demo(scenario, action):
            if action == "start":
                calls["n"] += 1
                if calls["n"] == 2:
                    raise KeyboardInterrupt
        deps.demo = demo
        with self.assertRaises(KeyboardInterrupt):
            eval_bench.run_live_benchmark([self.SPEC], 3, Args(), deps, on_record=seen.append)
        self.assertEqual([r.trial for r in seen], [1])

    def test_an_unexpected_error_in_one_trial_does_not_end_the_run(self):
        deps = self.deps()
        calls = {"n": 0}

        def demo(scenario, action):
            if action == "start":
                calls["n"] += 1
                if calls["n"] == 1:
                    raise subprocess.CalledProcessError(255, ["bash", "demo.sh"])
        deps.demo = demo
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            records = eval_bench.run_live_benchmark([self.SPEC], 2, Args(), deps)
        self.assertEqual([r.trial for r in records], [1, 2])
        self.assertEqual(records[0].measure_error, 1)
        self.assertEqual(records[0].observed_root, "ERROR")
        self.assertEqual(records[1].measure_error, 0)
        self.assertIn("Traceback", err.getvalue())
        self.assertIn("CalledProcessError", err.getvalue())

    def test_progress_is_printed_for_every_trial(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err):
            eval_bench.run_live_benchmark([self.SPEC], 2, Args(), self.deps())
        text = err.getvalue()
        self.assertEqual(text.count("[TRIAL] db_outage #1/2"), 2)  # start and end
        self.assertEqual(text.count("[TRIAL] db_outage #2/2"), 2)


if __name__ == "__main__":
    unittest.main()


class AlertMapCoversScenariosTests(unittest.TestCase):
    """L27: caddy_down had no target alert, so every live trial died with KeyError."""

    def test_every_live_scenario_has_a_target_alert(self):
        live = set(eval_bench.SCENARIOS) - {"vm2_host_outage"}  # powered off by hand, not run live
        self.assertEqual(live - set(eval_bench.ALERT_MAP), set())

    def test_caddy_down_waits_for_service_http_down(self):
        self.assertEqual(eval_bench.ALERT_MAP["caddy_down"], "ServiceHttpDown")


class EveryLiveScenarioRunsTests(unittest.TestCase):
    """L27: run each live scenario end to end on fakes, and check demo.sh accepts it,
    so a scenario-specific crash shows up here and not in the middle of a lab run."""

    LIVE = [n for n in eval_bench.SCENARIOS if n != "vm2_host_outage"]

    def test_each_scenario_completes_a_fake_trial(self):
        for name in self.LIVE:
            spec = eval_bench.SCENARIOS[name]
            with self.subTest(scenario=name):
                inc = [db_incident(T0 + 60, root=r, impacted=spec.expected_impacted) for r in spec.expected_roots]
                db = FakeDb(incidents=inc, received=T0 + 55, sent=T0 + 62, counts={"sent": 1, "edited": 1, "raw": 2})
                deps = FakeDeps(db)
                with contextlib.redirect_stdout(io.StringIO()):
                    rec = eval_bench.run_live_trial(spec, 1, Args(), deps, run_id="sweep")
                self.assertEqual(deps.demo_calls[:1], ["start"])
                self.assertIn("stop", deps.demo_calls)
                self.assertNotEqual(rec.detect_latency_s, eval_bench.ERROR)
                self.assertEqual(rec.detected, 1)

    def test_demo_sh_dry_run_accepts_each_scenario(self):
        for name in self.LIVE:
            for action in ("start", "stop"):
                with self.subTest(scenario=name, action=action):
                    out = subprocess.run(
                        ["bash", str(ROOT / "demo.sh"), "--vm2-ssh", "vm2", "--ec2-ssh", "ec2",
                         "--prom-url", "http://192.0.2.1:9090", "--dry-run", name, action],
                        cwd=ROOT, env={**__import__("os").environ, "MONI_SKIP_TEST_WINDOW": "1"},
                        capture_output=True, text=True, timeout=30)
                    self.assertEqual(out.returncode, 0, out.stderr[-300:])

    def test_live_mode_refuses_to_start_when_a_scenario_cannot_run(self):
        saved = eval_bench.ALERT_MAP.pop("caddy_down")
        try:
            with mock.patch.object(sys, "argv", ["eval_benchmark.py", "--mode", "live", "--scenarios", "db_outage,caddy_down"]), \
                 mock.patch.object(eval_bench, "run_live_benchmark") as run:
                with self.assertRaises(SystemExit) as ctx:
                    eval_bench.main()
            run.assert_not_called()
            self.assertIn("caddy_down", str(ctx.exception.code))
        finally:
            eval_bench.ALERT_MAP["caddy_down"] = saved


class EpochParsesPostgresTimestampsTests(unittest.TestCase):
    """L27: Postgres trims trailing zeros ('.74'); Python 3.10 on VM1 only reads 3 or 6
    fraction digits, so ~1 trial in 10 died with ValueError in the middle of the run."""

    def test_every_fraction_length_is_normalised_for_python_3_10(self):
        for text, want in [
            ("2026-12-13T08:18:44.74+00:00", "2026-12-13T08:18:44.740000+00:00"),
            ("2026-12-13T08:18:44.7+00:00", "2026-12-13T08:18:44.700000+00:00"),
            ("2026-12-13T08:18:44.12345+00:00", "2026-12-13T08:18:44.123450+00:00"),
            ("2026-12-13 08:18:44.1234567+00", "2026-12-13T08:18:44.123456+00:00"),
            ("2026-12-13T08:18:44Z", "2026-12-13T08:18:44+00:00"),
        ]:
            with self.subTest(text=text):
                self.assertEqual(eval_bench._iso_for_py310(text), want)

    def test_value_matches_the_true_instant(self):
        self.assertAlmostEqual(eval_bench._epoch("2026-12-13T08:18:44.74+00:00"),
                               eval_bench._epoch("2026-12-13T08:18:44.740+00:00"))
