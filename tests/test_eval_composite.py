"""L37: composite (multi-fault) scenario runner, against a fake lab clock and database."""

import importlib.util
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src/tools"))
spec = importlib.util.spec_from_file_location("eval_composite", ROOT / "src/tools/eval_composite.py")
comp = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = comp
spec.loader.exec_module(comp)

T0 = 1_797_000_000.0

# Seconds from a demo.sh start to the alert that marks it detected (lab ETAs).
DELAYS = {"db-down": {"WorkloadDatabaseDown": 70}, "gpu-lost": {"GpuLost": 140},
          "gpu-overheat": {"GpuOverheat": 340}, "mem-high": {"HostHighMemory": 200},
          "caddy-down": {"ServiceHttpDown": 70}, "disk-full": {"FilesystemAlmostFull": 130},
          "vm2-net-cut": {"HostDown": 70}, "icmp-drop": {"HostDown": 70},
          "vpn-cut": {"VpnTunnelDown": 70}, "net-loss": {"HostNetworkDegraded": 260}}


class FakeDb:
    def __init__(self):
        self.incidents = []
        self.rows = []
        self.windows = {}

    def open_window(self, run_id, scenario, trial, started_at):
        self.windows[1] = [run_id, scenario, trial, started_at, None]
        return 1

    def close_window(self, window_id, ended_at):
        self.windows[window_id][4] = ended_at

    def trial_incidents(self, since):
        return list(self.incidents)

    def ring_rows(self, since, until):
        return [r for r in self.rows if since <= r["t"] <= until]


class FakeDeps:
    def __init__(self, db):
        self.db = db
        self.t = T0
        self.started = {}
        self.calls = []

    def now(self):
        return self.t

    def sleep(self, seconds):
        self.t += max(0.0, seconds)

    def demo(self, scenario, action):
        self.calls.append((round(self.t - T0), scenario, action))
        if action == "start":
            self.started[scenario] = self.t
        else:
            for it in self.db.incidents:
                it["status"] = "resolved"
                it["resolved_at"] = self.t + 30

    def fire_time(self, alertname):
        times = [t0 + DELAYS[s][alertname] for s, t0 in self.started.items() if alertname in DELAYS.get(s, {})]
        return min(times) if times else None

    def wait_alert(self, alertname, timeout_s):
        fired = self.fire_time(alertname)
        if fired is None or fired > self.t + timeout_s:
            self.t += timeout_s
            raise TimeoutError(alertname)
        self.t = max(self.t, fired)
        return self.t


def card(db, inc_id, root, t, first_root=None, body=""):
    db.incidents.append({"id": inc_id, "root": root, "status": "open"})
    db.rows.append({"incident_id": inc_id, "kind": "card", "ring": True, "root": first_root or root,
                    "t": t, "body": body})


class CompositeCatalogTests(unittest.TestCase):
    def test_catalog_covers_every_weakness_and_scenario_of_the_plan(self):
        groups = {s.group for s in comp.COMPOSITES.values()}
        self.assertEqual(groups, {"W1", "W2", "W3", "E4", "storm", "single"})
        self.assertIn("w3_trap_loss_db", comp.COMPOSITES)
        storm = comp.COMPOSITES["storm_four_faults"]
        self.assertEqual(len(storm.expected_roots), 4)

    def test_every_step_uses_a_demo_scenario_and_a_known_alert(self):
        demo = (ROOT / "demo.sh").read_text()
        rules = "".join(p.read_text() for p in (ROOT / "deploy/vm1-monitoring/prometheus/rules").glob("*.yml"))
        for c in comp.COMPOSITES.values():
            for step in c.steps:
                with self.subTest(composite=c.name, step=step.scenario):
                    self.assertRegex(demo, rf"\n  (\S+\|)*{step.scenario}(\|\S+)*\)\n")
                    self.assertIn(f"alert: {step.detect}", rules)
                    if step.after:
                        self.assertIn(f"alert: {step.after}", rules)


    def test_nothing_needs_ssh_to_ec2_after_the_tunnel_is_cut(self):
        """Lab 14/12 14:32: 'caddy-down start' runs over SSH to EC2, which rides the Tailscale
        tunnel: started 10 s after vpn-cut it failed 3/3 (exit 255). EC2 steps go first."""
        ec2_steps = {"caddy-down"}
        for c in comp.COMPOSITES.values():
            names = [s.scenario for s in c.steps]
            if "vpn-cut" in names:
                cut = names.index("vpn-cut")
                with self.subTest(composite=c.name):
                    self.assertFalse(ec2_steps & set(names[cut + 1:]))


class CompositeRunTests(unittest.TestCase):
    def run_one(self, name, cards=None):
        db = FakeDb()
        deps = FakeDeps(db)
        orig_demo = deps.demo

        def demo(scenario, action):
            orig_demo(scenario, action)
            if action == "start" and cards:
                for inc_id, root, after, kw in cards.get(scenario, []):
                    card(db, inc_id, root, deps.t + after, **kw)
        deps.demo = demo
        rec = comp.run_composite_trial(comp.COMPOSITES[name], 1, deps=deps, run_id="t")
        return rec, deps, db

    def test_offsets_are_measured_from_the_composite_start(self):
        _, deps, _ = self.run_one("w1_db_then_gpu")
        starts = [(t, s) for t, s, a in deps.calls if a == "start"]
        self.assertEqual(starts, [(0, "db-down"), (40, "gpu-lost")])

    def test_after_firing_waits_for_the_alert_then_the_offset(self):
        _, deps, _ = self.run_one("w3_mem_then_db")
        starts = [(t, s) for t, s, a in deps.calls if a == "start"]
        self.assertEqual(starts, [(0, "mem-high"), (230, "db-down")])  # HostHighMemory at 200 + 30

    def test_faults_are_held_60_s_after_the_last_detection_and_stopped_in_reverse(self):
        _, deps, _ = self.run_one("w1_db_then_gpu")
        stops = [(t, s) for t, s, a in deps.calls if a == "stop"]
        # db detected at 70, gpu at 40 + 140 = 180: hold until 240.
        self.assertEqual(stops, [(240, "gpu-lost"), (240, "db-down")])

    def test_a_failing_start_still_stops_what_was_started(self):
        db = FakeDb()
        deps = FakeDeps(db)
        orig = deps.demo

        def demo(scenario, action):
            if scenario == "gpu-lost" and action == "start":
                raise RuntimeError("ssh lỗi")
            orig(scenario, action)
        deps.demo = demo
        rec = comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=deps, run_id="t")
        self.assertEqual([c for c in deps.calls if c[2] == "stop"], [(0 + 40, "db-down", "stop")])
        self.assertEqual(rec["measure_error"], 1)

    def test_per_fault_scores_first_card_root_and_delay(self):
        rec, _, _ = self.run_one("w1_db_then_gpu", cards={
            "db-down": [(1, "workload-db", 72, {})],
            "gpu-lost": [(2, "gpu-0", 142, {})],
        })
        self.assertEqual(rec["roots_ok"], 1)
        self.assertEqual(rec["observed_roots"], "gpu-0,workload-db")
        self.assertEqual(rec["rings"], 2)
        faults = {f["root"]: f for f in rec["faults"]}
        self.assertEqual(faults["workload-db"]["card_s"], 72)
        self.assertEqual(faults["gpu-0"]["card_s"], 142)  # from the gpu step's own start
        self.assertEqual(faults["gpu-0"]["first_root_ok"], 1)

    def test_a_first_card_on_the_wrong_root_is_scored_wrong(self):
        rec, _, _ = self.run_one("w2_vpn_and_caddy", cards={
            "caddy-down": [(2, "cloud-ingress", 72, {})],
            "vpn-cut": [(1, "vpn-tunnel", 60, {"first_root": "cloud-workload"})],
        })
        faults = {f["root"]: f for f in rec["faults"]}
        self.assertEqual(faults["vpn-tunnel"]["first_root_ok"], 0)
        self.assertEqual(rec["roots_ok"], 1)

    def test_precursor_is_checked_on_the_outage_card_body(self):
        body = "🔴 [CRITICAL] Sự cố #2 — gốc: workload-db\n• Dấu hiệu từ trước: HostHighMemory@workload-vm2 (từ 16:00:00)"
        rec, _, _ = self.run_one("w3_mem_then_db", cards={
            "mem-high": [(1, "anomaly:workload-vm2", 205, {})],
            "db-down": [(2, "workload-db", 72, {"body": body})],
        })
        self.assertEqual(rec["precursor_ok"], 1)

    def test_trap_must_not_show_a_precursor(self):
        body = "🔴 [CRITICAL] Sự cố #1 — gốc: workload-db\n• Dấu hiệu từ trước: HostNetworkDegraded@workload-vm2"
        rec, _, _ = self.run_one("w3_trap_loss_db", cards={
            "db-down": [(1, "workload-db", 72, {"body": body})],
            "net-loss": [(2, "anomaly:workload-vm2", 262, {})],
        })
        self.assertEqual(rec["precursor_ok"], 0)

    def test_missing_detection_is_reported_not_invented(self):
        db = FakeDb()
        deps = FakeDeps(db)
        deps.fire_time = lambda name: None
        rec = comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=deps, run_id="t")
        self.assertEqual([f["detected"] for f in rec["faults"]], [0, 0])
        self.assertEqual(rec["roots_ok"], 0)


if __name__ == "__main__":
    unittest.main()


def sink_line(t, arm, status, names, host="workload-vm2"):
    alerts = [{"status": status, "labels": {"alertname": n, "host": host}} for n in names]
    return {"received_at": T0 + t, "arm": arm, "body": {"status": status, "alerts": alerts}}


def trial_record(name="w1_db_then_gpu", t0=T0, trial=1):
    return {"composite": name, "trial": trial, "t0_iso": comp.bench._iso_from_epoch(t0)}


class CompareTests(unittest.TestCase):
    """L43: per-fault comparison Engine / B1 / B2 over the same composite trials."""

    def test_b1_second_fault_waits_for_group_interval_engine_does_not(self):
        sink = [sink_line(100, "B1", "firing", ["WorkloadDatabaseDown"]),
                sink_line(400, "B1", "firing", ["GpuLost", "WorkloadDatabaseDown"]),
                sink_line(100, "B2", "firing", ["WorkloadDatabaseDown"]),
                sink_line(200, "B2", "firing", ["GpuLost"])]
        ledger = [{"incident_id": 1, "ring": True, "root": "workload-db", "t": T0 + 72},
                  {"incident_id": 2, "ring": True, "root": "gpu-0", "t": T0 + 180}]
        incidents = [{"id": 1, "root": "workload-db"}, {"id": 2, "root": "gpu-0"}]
        rows = comp.compare([trial_record()], sink, ledger, incidents)
        gpu = {r["arm"]: r for r in rows if r["scenario"] == "gpu-lost"}
        self.assertEqual(gpu["Engine"]["told_s"], 140.0)   # from its own start, t0 + 40
        self.assertEqual(gpu["B1"]["told_s"], 360.0)
        self.assertEqual(gpu["B2"]["told_s"], 160.0)
        self.assertEqual(gpu["B1"]["mixed"], 1)            # arrived together with the db alert
        self.assertEqual(gpu["B2"]["mixed"], 0)

    def test_a_fault_never_named_by_an_arm_is_masked(self):
        sink = [sink_line(80, "B1", "firing", ["VpnTunnelDown"], host="cloud-workload")]
        ledger = [{"incident_id": 1, "ring": True, "root": "cloud-ingress", "t": T0 + 70},
                  {"incident_id": 2, "ring": True, "root": "vpn-tunnel", "t": T0 + 85}]
        incidents = [{"id": 1, "root": "cloud-ingress"}, {"id": 2, "root": "vpn-tunnel"}]
        rows = comp.compare([trial_record("w2_vpn_and_caddy")], sink, ledger, incidents)
        caddy = {r["arm"]: r for r in rows if r["scenario"] == "caddy-down"}
        self.assertEqual((caddy["B1"]["masked"], caddy["B1"]["told_s"]), (1, comp.bench.NA))
        self.assertEqual(caddy["Engine"]["masked"], 0)

    def test_rings_count_every_message_of_an_arm_in_the_trial(self):
        sink = [sink_line(100, "B1", "firing", ["WorkloadDatabaseDown"]),
                sink_line(700, "B1", "resolved", ["WorkloadDatabaseDown"]),
                sink_line(5000, "B1", "firing", ["WorkloadDatabaseDown"])]   # another trial
        rows = comp.compare([trial_record()], sink, [], [])
        b1 = [r for r in rows if r["arm"] == "B1"]
        self.assertEqual({r["trial_rings"] for r in b1}, {2})

    def test_summary_gives_medians_and_masked_counts_per_composite(self):
        sink = [sink_line(100, "B1", "firing", ["WorkloadDatabaseDown"]),
                sink_line(400, "B1", "firing", ["GpuLost", "WorkloadDatabaseDown"])]
        rows = comp.compare([trial_record()], sink, [], [])
        text = comp.render_compare(rows)
        self.assertIn("w1_db_then_gpu", text)
        self.assertIn("gpu-lost", text)
        self.assertIn("360", text)

    def test_the_run_records_when_each_step_really_started(self):
        db = FakeDb()
        deps = FakeDeps(db)
        rec = comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=deps, run_id="t")
        self.assertEqual([f["started_s"] for f in rec["faults"]], [0.0, 40.0])


class ReadRecordsTests(unittest.TestCase):
    def test_trials_with_a_measure_error_are_left_out(self):
        """Night 1 (14/12): the three w2_vpn_and_caddy trials where caddy-down never started."""
        import csv as _csv, tempfile as _tmp
        with _tmp.TemporaryDirectory() as d:
            path = Path(d) / "c.csv"
            with path.open("w", newline="", encoding="utf-8") as fh:
                w = _csv.DictWriter(fh, fieldnames=comp.FIELDS, restval="")
                w.writeheader()
                w.writerow({"composite": "w2_vpn_and_caddy", "trial": 1, "measure_error": 1, "faults": "[]"})
                w.writerow({"composite": "w1_db_then_gpu", "trial": 1, "measure_error": 0, "faults": "[]"})
            kept = comp.read_records([str(path)])
        self.assertEqual([r["composite"] for r in kept], ["w1_db_then_gpu"])


class HoldTests(unittest.TestCase):
    """L45: --hold sets how long faults stay after the last detection (night 2 runs W1 with
    360 s so that B1's group_interval delay is measured, not scored as 'not told')."""

    def test_hold_is_a_parameter_of_the_trial(self):
        db = FakeDb()
        deps = FakeDeps(db)
        comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=deps, run_id="t", hold_s=360)
        stops = [(t, s) for t, s, a in deps.calls if a == "stop"]
        self.assertEqual(stops, [(180 + 360, "gpu-lost"), (180 + 360, "db-down")])

    def test_the_record_says_which_hold_was_used(self):
        db = FakeDb()
        rec = comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=FakeDeps(db), run_id="t", hold_s=360)
        self.assertEqual(rec["hold_s"], 360)
        self.assertIn("hold_s", comp.FIELDS)

    def test_cli_rejects_a_hold_past_the_fault_guards(self):
        with self.assertRaises(SystemExit):
            comp.main(["--dry-run", "-s", "w1_db_then_gpu", "--hold", "900"])


class DetectTimeTests(unittest.TestCase):
    """L46: night 1 storm: db detected at ~70 s after its start was recorded as ~105 s,
    because the runner waited for the GPU alert first. detect_s must be when the alert
    really started firing, whatever order the runner waits in."""

    def test_detect_time_is_the_alerts_own_start_not_when_the_runner_looked(self):
        db = FakeDb()
        deps = FakeDeps(db)
        deps.alert_started = lambda name, since: deps.fire_time(name)
        rec = comp.run_composite_trial(comp.COMPOSITES["storm_four_faults"], 1, deps=deps, run_id="t")
        faults = {f["scenario"]: f for f in rec["faults"]}
        self.assertEqual(faults["db-down"]["detect_s"], 70.0)        # started at 20, fired at 90
        self.assertEqual(faults["gpu-lost"]["detect_s"], 140.0)

    def test_without_that_lookup_the_old_reading_stays(self):
        db = FakeDb()
        rec = comp.run_composite_trial(comp.COMPOSITES["w1_db_then_gpu"], 1, deps=FakeDeps(db), run_id="t")
        self.assertEqual([f["detect_s"] for f in rec["faults"]], [70.0, 140.0])


class SingleFaultTests(unittest.TestCase):
    """L49: the five single-fault scenarios of 13/12 as one-step composites, so the control
    run uses the same hold, real start times and per-fault Engine/B1/B2 scoring."""

    def test_the_five_single_faults_of_13_12_are_there(self):
        singles = {c.name: c for c in comp.COMPOSITES.values() if c.group == "single"}
        self.assertEqual({c.steps[0].scenario for c in singles.values()},
                         {"db-down", "caddy-down", "gpu-lost", "disk-full", "vpn-cut"})
        self.assertTrue(all(len(c.steps) == 1 for c in singles.values()))

    def test_a_single_fault_runs_holds_and_stops(self):
        db = FakeDb()
        deps = FakeDeps(db)
        rec = comp.run_composite_trial(comp.COMPOSITES["single_db"], 1, deps=deps, run_id="t")
        self.assertEqual([(t, s, a) for t, s, a in deps.calls], [(0, "db-down", "start"), (130, "db-down", "stop")])
        self.assertEqual(rec["expected_roots"], "workload-db")


class PingThenCutTests(unittest.TestCase):
    """L50: E4 needs a case where it changes the outcome: ping blocked first (a 'mất quan sát'
    card), then VM2 really cut off. The right answer is ONE card, rooted at workload-vm2:
    the lost-observation card turned into the outage, not a second card beside it."""

    def test_the_scenario_and_its_answer(self):
        c = comp.COMPOSITES["e4_ping_then_cut"]
        self.assertEqual([s.scenario for s in c.steps], ["icmp-drop", "vm2-net-cut"])
        self.assertEqual(c.steps[1].after, "HostDown")
        self.assertEqual(c.expected_roots, ("workload-vm2",))

    def test_one_outage_card_scores_right_and_two_cards_score_wrong(self):
        def run(cards):
            db = FakeDb()
            deps = FakeDeps(db)
            orig = deps.demo

            def demo(scenario, action):
                orig(scenario, action)
                if action == "start":
                    for inc_id, root, after in cards.get(scenario, []):
                        card(db, inc_id, root, deps.t + after)
            deps.demo = demo
            return comp.run_composite_trial(comp.COMPOSITES["e4_ping_then_cut"], 1, deps=deps, run_id="t")
        one = run({"icmp-drop": [(1, "workload-vm2", 72)]})      # the lost-observation card, relocated
        two = run({"icmp-drop": [(1, "anomaly:workload-vm2", 72)], "vm2-net-cut": [(2, "workload-vm2", 70)]})
        self.assertEqual((one["roots_ok"], two["roots_ok"]), (1, 0))
