"""L26 · RQ2: the same recorded alerts through raw Alertmanager, a well configured
Alertmanager (group_by + inhibit_rules) and the Engine."""

from pathlib import Path
import importlib.util
import sys
import unittest
import unittest.mock
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("eval_rq2", ROOT / "src/tools/eval_rq2.py")
rq2 = importlib.util.module_from_spec(spec)
sys.modules["eval_rq2"] = rq2  # dataclasses look their module up
spec.loader.exec_module(rq2)

BASELINE = rq2.load_config(ROOT / "deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml")


def alert(name, start, end, **labels):
    labels.setdefault("alertname", name)
    return rq2.Alert(name=name, labels=labels, start=float(start), end=float(end))


class MatcherTests(unittest.TestCase):
    def test_four_operators_and_missing_label_is_empty(self):
        labels = {"alertname": "HostDown", "host": "workload-vm2"}
        self.assertTrue(rq2.matches(['alertname="HostDown"'], labels))
        self.assertTrue(rq2.matches(['alertname!="ContainerDown"'], labels))
        self.assertTrue(rq2.matches(['alertname=~"Host.*"'], labels))
        self.assertFalse(rq2.matches(['alertname!~"HostDown|Watchdog"'], labels))
        self.assertTrue(rq2.matches(['service=""'], labels))
        self.assertFalse(rq2.matches(['alertname=~"Host"'], labels), "regex is anchored like Alertmanager")


class InhibitTests(unittest.TestCase):
    def test_host_down_inhibits_the_same_host_only(self):
        hd = alert("HostDown", 0, 600, host="workload-vm2", severity="critical")
        same = alert("ContainerDown", 10, 600, host="workload-vm2")
        other = alert("ContainerDown", 10, 600, host="cloud-workload")
        alerts = [hd, same, other]
        self.assertTrue(rq2.inhibited(same, 20, alerts, BASELINE.inhibit))
        self.assertFalse(rq2.inhibited(other, 20, alerts, BASELINE.inhibit))
        self.assertFalse(rq2.inhibited(hd, 20, alerts, BASELINE.inhibit))

    def test_source_must_be_firing_at_that_moment(self):
        hd = alert("HostDown", 0, 30, host="workload-vm2")
        ctr = alert("ContainerDown", 10, 600, host="workload-vm2")
        self.assertTrue(rq2.inhibited(ctr, 20, [hd, ctr], BASELINE.inhibit))
        self.assertFalse(rq2.inhibited(ctr, 60, [hd, ctr], BASELINE.inhibit))


class ArmTests(unittest.TestCase):
    def vpn_cut(self):
        return [alert("VpnTunnelDown", 0, 300, node="vpn-tunnel", moni_state="down", severity="warning"),
                alert("HostDown", 20, 300, host="cloud-workload", moni_state="down", severity="critical"),
                alert("ExporterDown", 25, 300, host="cloud-workload", job="node", moni_state="unknown")]

    def test_raw_sends_one_message_per_alert(self):
        res = rq2.simulate_raw(self.vpn_cut())
        self.assertEqual(res.messages, 3)
        self.assertEqual(res.false_down(expected_down={"VpnTunnelDown"}), 1)  # HostDown of a live EC2

    def test_baseline_inhibits_what_goes_through_the_cut_tunnel(self):
        res = rq2.simulate_alertmanager(self.vpn_cut(), BASELINE)
        self.assertEqual(res.false_down(expected_down={"VpnTunnelDown"}), 0)
        self.assertIn("VpnTunnelDown", res.first_message)

    def test_alerts_inside_group_wait_share_one_message(self):
        a = [alert("WorkloadDatabaseDown", 0, 600, host="workload-vm2", moni_state="down"),
             alert("ContainerDown", 10, 600, host="workload-vm2", container_label_com_docker_compose_service="postgres",
                   moni_state="down")]
        res = rq2.simulate_alertmanager(a, BASELINE)
        self.assertEqual(res.messages, 1)
        self.assertEqual(res.first_message, ["WorkloadDatabaseDown"])  # ContainerDown inhibited (rule 4)

    def test_a_late_alert_waits_for_the_next_group_interval(self):
        a = [alert("HostHighCpu", 0, 900, host="workload-vm2"),
             alert("HostHighMemory", 120, 900, host="workload-vm2")]
        res = rq2.simulate_alertmanager(a, BASELINE)
        self.assertEqual(res.messages, 2)            # first flush at 30 s, update at 30 s + 5 min
        self.assertEqual(res.resolved_messages, 1)

    def test_different_hosts_are_different_groups(self):
        a = [alert("WorkloadDatabaseDown", 0, 300, host="workload-vm2"),
             alert("ServiceHttpDown", 5, 300, host="cloud-workload", service="cloud-ingress")]
        self.assertEqual(rq2.simulate_alertmanager(a, BASELINE).messages, 2)


class WindowTests(unittest.TestCase):
    def test_postgres_time_with_two_fraction_digits(self):
        self.assertAlmostEqual(rq2._epoch("2026-12-13T08:18:44.74+00:00"), rq2._epoch("2026-12-13T08:18:44.740+00:00"))

    def test_a_window_stops_where_the_next_trial_starts(self):
        wins = [{"id": 1, "started_at": 0.0, "ended_at": 600.0}, {"id": 2, "started_at": 900.0, "ended_at": 1500.0}]
        spans = rq2.window_spans(wins)
        self.assertEqual(spans[1], (-30.0, 870.0))     # not 600 + 900: the next trial begins at 900
        self.assertEqual(spans[2], (870.0, 2400.0))


class EndToEndTests(unittest.TestCase):
    def test_vpn_trial_from_exported_json_gives_one_row_per_trial(self):
        data = {
            "windows": [{"id": 7, "run_id": "bench-x", "scenario": "vpn_tunnel_cut", "trial": 1,
                         "started_at": "2026-12-13T05:00:00+00:00", "ended_at": "2026-12-13T05:05:00+00:00"}],
            "episodes": [
                {"alertname": "VpnTunnelDown", "labels": {"node": "vpn-tunnel", "moni_state": "down"},
                 "start": "2026-12-13T05:01:00+00:00", "end": "2026-12-13T05:04:00+00:00"},
                {"alertname": "HostDown", "labels": {"host": "cloud-workload", "moni_state": "down"},
                 "start": "2026-12-13T05:01:20+00:00", "end": "2026-12-13T05:04:00+00:00"}],
            "cards": [{"action": "send", "sent_at": "2026-12-13T05:01:40+00:00", "root": "vpn-tunnel"},
                      {"action": "edit", "sent_at": "2026-12-13T05:04:30+00:00", "root": "vpn-tunnel"}]}
        rows = rq2.evaluate(data, BASELINE)
        self.assertEqual(len(rows), 1)
        r = rows[0]
        self.assertEqual((r["A_msgs"], r["A_false_down"]), (2, 1))
        self.assertEqual(r["B_false_down"], 0)
        self.assertEqual((r["C_cards"], r["C_edits"], r["C_root_correct"]), (1, 1, 1))
        table = rq2.render(rows)
        self.assertIn("| vpn_tunnel_cut | 1 |", table)


class RealArmBTests(unittest.TestCase):
    """L28: arm B measured from what the shadow Alertmanager really sent (am_sink)."""

    def note(self, at, status, *alerts):
        return {"received_at": at, "body": {"status": status, "alerts": [
            {"status": s, "labels": dict(l, alertname=n)} for n, s, l in alerts]}}

    def test_counts_firing_notifications_in_the_window_and_what_they_told(self):
        lines = [
            self.note(5.0, "firing", ("VpnTunnelDown", "firing", {"moni_state": "down"})),
            self.note(40.0, "firing", ("HostDown", "firing", {"host": "cloud-workload", "moni_state": "down"}),
                      ("VpnTunnelDown", "firing", {"moni_state": "down"})),
            self.note(400.0, "resolved", ("VpnTunnelDown", "resolved", {"moni_state": "down"})),
            self.note(5000.0, "firing", ("HostHighCpu", "firing", {})),          # another trial
        ]
        res = rq2.arm_from_sink(lines, 0.0, 1000.0)
        self.assertEqual((res.messages, res.resolved_messages), (2, 1))
        self.assertEqual(res.first_message, ["VpnTunnelDown"])
        self.assertEqual(res.false_down(expected_down={"VpnTunnelDown"}), 1)

    def test_rows_carry_the_real_b_only_when_the_sink_was_recorded(self):
        win = [{"id": 1, "run_id": "r", "scenario": "vpn_tunnel_cut", "trial": 1,
                "started_at": 0.0, "ended_at": 300.0}]
        base = {"windows": win, "episodes": [], "cards": []}
        self.assertEqual(rq2.evaluate(base, BASELINE)[0]["Breal_msgs"], "")
        data = dict(base, sink=[self.note(10.0, "firing", ("VpnTunnelDown", "firing", {}))])
        self.assertEqual(rq2.evaluate(data, BASELINE)[0]["Breal_msgs"], 1)
        self.assertIn("B thật", rq2.render(rq2.evaluate(data, BASELINE)))


class ShadowAlertmanagerWiringTests(unittest.TestCase):
    """L28/L30: two shadow Alertmanagers (B1, B2) get every alert; B1 may page only its own
    Telegram group, B2 pages no one; both write every notification to am-sink."""

    def setUp(self):
        import yaml
        self.compose = yaml.safe_load((ROOT / "deploy/vm1-monitoring/compose.yaml").read_text(encoding="utf-8"))
        self.prom = yaml.safe_load((ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml").read_text(encoding="utf-8"))
        self.b1 = yaml.safe_load(B1_FILE.read_text(encoding="utf-8"))
        self.b2 = yaml.safe_load(B2_FILE.read_text(encoding="utf-8"))

    def test_prometheus_sends_to_all_three_alertmanagers(self):
        targets = [t for am in self.prom["alerting"]["alertmanagers"] for sc in am["static_configs"] for t in sc["targets"]]
        self.assertEqual(sorted(targets), ["alertmanager-baseline-b2:9093", "alertmanager-baseline:9093", "alertmanager:9093"])

    def test_shadow_services_exist_publish_no_port_and_are_limited(self):
        for name in ("alertmanager-baseline", "alertmanager-baseline-b2", "am-sink"):
            svc = self.compose["services"][name]
            self.assertNotIn("ports", svc, name)
            self.assertIn("mem_limit", svc, name)

    def test_each_arm_writes_to_its_own_sink_path(self):
        def hooks(doc):
            return [w["url"] for r in doc["receivers"] for w in r.get("webhook_configs", [])]
        self.assertEqual(hooks(self.b1), ["http://am-sink:8080/b1"])
        self.assertEqual(hooks(self.b2), ["http://am-sink:8080/b2"])
        for doc in (self.b1, self.b2):
            self.assertTrue(all(w.get("send_resolved") for r in doc["receivers"] for w in r.get("webhook_configs", [])))

    def test_b2_never_pages_anyone(self):
        self.assertNotIn("telegram_configs", B2_FILE.read_text(encoding="utf-8"))

    def test_b1_telegram_block_is_removed_when_no_chat_is_set(self):
        import yaml
        out = render_b1(chat_id="")
        doc = yaml.safe_load(out)
        self.assertFalse(any(r.get("telegram_configs") for r in doc["receivers"]))
        self.assertEqual([w["url"] for r in doc["receivers"] for w in r.get("webhook_configs", [])], ["http://am-sink:8080/b1"])

    def test_b1_telegram_goes_to_the_baseline_chat_only(self):
        import yaml
        doc = yaml.safe_load(render_b1(chat_id="-1009876543210"))
        tg = [t for r in doc["receivers"] for t in r.get("telegram_configs", [])]
        self.assertEqual([t["chat_id"] for t in tg], [-1009876543210])
        self.assertEqual(tg[0]["bot_token_file"], "/etc/alertmanager/telegram_bot_token")
        self.assertTrue(tg[0]["send_resolved"])

    def test_b1_render_refuses_a_chat_id_that_is_not_a_number(self):
        with self.assertRaises(subprocess.CalledProcessError):
            render_b1(chat_id="-100; rm -rf /")


B1_FILE = ROOT / "deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline.yml"
B2_FILE = ROOT / "deploy/vm1-monitoring/alertmanager/baseline/alertmanager-baseline-b2.yml"
RENDER = ROOT / "deploy/vm1-monitoring/alertmanager/baseline/render-b1.sh"


def render_b1(chat_id: str) -> str:
    import os, tempfile
    with tempfile.TemporaryDirectory() as tmp:
        out = Path(tmp) / "b1.yml"
        subprocess.run(["sh", str(RENDER), str(B1_FILE), str(out)], check=True, capture_output=True,
                       env={**os.environ, "AM_B1_CHAT_ID": chat_id})
        return out.read_text(encoding="utf-8")


def alert_at(name, start, end, **labels):
    return alert(name, start, end, **labels)


def first_time_told(res, name):
    """Second at which the arm first notified `name` as firing (None: never)."""
    for t, names in res.sent:
        if name in names:
            return t
    return None


class PreRegisteredB1B2Tests(unittest.TestCase):
    """L30: predictions written BEFORE Engine v2 (docs/rq2-protocol.md). The simulator follows
    Alertmanager v0.28.1: an inhibited alert still inhibits others (inhibit/inhibit.go)."""

    def setUp(self):
        self.b1 = rq2.load_config(B1_FILE)
        self.b2 = rq2.load_config(B2_FILE)

    def test_configs_are_what_the_protocol_says(self):
        self.assertEqual((self.b1.group_by, self.b1.group_wait, self.b1.group_interval), (["host"], 30, 300))
        self.assertEqual((self.b2.group_by, self.b2.group_wait, self.b2.group_interval), (["host", "alertname"], 30, 60))
        self.assertEqual(len(self.b1.inhibit), 9)

    def test_w1_second_fault_on_the_same_host_waits_for_group_interval_in_b1_only(self):
        a = [alert_at("WorkloadDatabaseDown", 0, 900, host="workload-vm2", severity="critical", moni_state="down"),
             alert_at("GpuLost", 40, 900, host="workload-vm2", severity="critical", moni_state="down")]
        b1, b2 = rq2.simulate_alertmanager(a, self.b1), rq2.simulate_alertmanager(a, self.b2)
        self.assertGreaterEqual(first_time_told(b1, "GpuLost"), 300)
        self.assertLessEqual(first_time_told(b2, "GpuLost"), 75)

    def test_w2_icmp_loss_hides_a_dead_database_in_b1_not_b2(self):
        a = [alert_at("HostDown", 0, 400, host="workload-vm2", severity="critical", moni_state="down"),
             alert_at("WorkloadDatabaseDown", 10, 400, host="workload-vm2", severity="critical", moni_state="down")]
        self.assertIsNone(first_time_told(rq2.simulate_alertmanager(a, self.b1), "WorkloadDatabaseDown"))
        self.assertIsNotNone(first_time_told(rq2.simulate_alertmanager(a, self.b2), "WorkloadDatabaseDown"))

    def test_w2_an_inhibited_hostdown_still_hides_caddy_in_b1(self):
        a = [alert_at("VpnTunnelDown", 0, 300, node="vpn-tunnel", severity="warning", moni_state="down"),
             alert_at("HostDown", 15, 300, host="cloud-workload", severity="critical", moni_state="down"),
             alert_at("ServiceHttpDown", 5, 300, host="cloud-workload", service="cloud-ingress", severity="critical",
                      moni_state="down")]
        b1, b2 = rq2.simulate_alertmanager(a, self.b1), rq2.simulate_alertmanager(a, self.b2)
        self.assertIsNone(first_time_told(b1, "HostDown"))
        self.assertIsNone(first_time_told(b1, "ServiceHttpDown"))
        self.assertIsNone(first_time_told(b2, "HostDown"))
        self.assertIsNotNone(first_time_told(b2, "ServiceHttpDown"))

    def test_rule_3b_vpn_cut_hides_network_degraded_on_ec2(self):
        a = [alert_at("VpnTunnelDown", 0, 300, node="vpn-tunnel", severity="warning"),
             alert_at("HostNetworkDegraded", 20, 300, host="cloud-workload", severity="warning", moni_state="anomaly")]
        for cfg in (self.b1, self.b2):
            self.assertIsNone(first_time_told(rq2.simulate_alertmanager(a, cfg), "HostNetworkDegraded"))

    def test_rule_8_dead_database_hides_its_container_restarts(self):
        a = [alert_at("WorkloadDatabaseDown", 0, 600, host="workload-vm2", severity="critical"),
             alert_at("ContainerRestarting", 20, 600, host="workload-vm2", severity="warning",
                      container_label_com_docker_compose_service="postgres")]
        for cfg in (self.b1, self.b2):
            self.assertIsNone(first_time_told(rq2.simulate_alertmanager(a, cfg), "ContainerRestarting"))


class LoadSinkTests(unittest.TestCase):
    def test_parses_lines_and_returns_none_when_the_sink_is_not_deployed(self):
        out = '{"received_at": 1.5, "body": {"status": "firing", "alerts": []}}\n\n'
        self.assertEqual(rq2.load_sink(Path("x"), run=lambda c: out)[0]["received_at"], 1.5)
        import subprocess

        def boom(c):
            raise subprocess.CalledProcessError(1, c)
        with unittest.mock.patch("sys.stderr"):
            self.assertIsNone(rq2.load_sink(Path("x"), run=boom))


class FirstCardRootTests(unittest.TestCase):
    """L31 · E0: C is scored on the root its FIRST card showed, and rings are counted."""

    def data(self, cards):
        win = [{"id": 1, "run_id": "r", "scenario": "vpn_tunnel_cut", "trial": 1,
                "started_at": 0.0, "ended_at": 300.0}]
        return {"windows": win, "episodes": [], "cards": cards}

    def test_a_relocated_root_scores_the_first_card_wrong(self):
        cards = [
            {"action": "send", "kind": "card", "ring": True, "sent_at": 90.0, "root": "vpn-tunnel",
             "card_root": "cloud-workload"},
            {"action": "edit", "kind": "edit", "ring": False, "sent_at": 100.0, "root": "vpn-tunnel",
             "card_root": "vpn-tunnel"},
        ]
        row = rq2.evaluate(self.data(cards), BASELINE)[0]
        self.assertEqual(row["C_first_root_ok"], 0)
        self.assertEqual(row["C_root_correct"], 1)     # the final root is still right
        self.assertEqual(row["C_rings"], 1)
        self.assertEqual(row["C_right_root_after_s"], 10.0)

    def test_replies_ring_but_are_not_cards(self):
        cards = [
            {"action": "send", "kind": "card", "ring": True, "sent_at": 90.0, "root": "vpn-tunnel", "card_root": "vpn-tunnel"},
            {"action": "send", "kind": "reply", "ring": True, "sent_at": 95.0, "root": "vpn-tunnel", "card_root": "vpn-tunnel"},
        ]
        row = rq2.evaluate(self.data(cards), BASELINE)[0]
        self.assertEqual((row["C_cards"], row["C_rings"], row["C_first_root_ok"]), (1, 2, 1))

    def test_rows_from_before_the_ledger_say_unknown(self):
        cards = [{"action": "send", "sent_at": 90.0, "root": "vpn-tunnel"}]
        row = rq2.evaluate(self.data(cards), BASELINE)[0]
        self.assertEqual((row["C_cards"], row["C_first_root_ok"], row["C_rings"]), (1, "", ""))


if __name__ == "__main__":
    unittest.main()
