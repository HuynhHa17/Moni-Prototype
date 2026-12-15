"""L41: replay a lab dump (events, evidence snapshots, DAG, test windows) through Engine variants."""

import importlib.util
import json
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src/tools"))
spec = importlib.util.spec_from_file_location("replay_engine", ROOT / "src/tools/replay_engine.py")
replay = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = replay
spec.loader.exec_module(replay)

T0 = 1_797_000_000.0
DAG = {"nodes": [
    {"id": "vpn-tunnel", "kind": "tunnel"},
    {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
    {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"]},
]}


def iso(t):
    return replay.format_time(T0 + t)


def series(metric, value, **labels):
    return {"metric": metric, "labels": labels, "min": float(value), "max": float(value)}


EC2_CUT = [
    series("probe_success", 0, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    series("up", 0, job="node", host="cloud-workload", path="tailscale"),
    series("probe_success", 1, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
]


def event(t, status, fp, name, starts, ends=None, **labels):
    labels = {"alertname": name, **labels}
    return {"type": "event", "received_at": iso(t), "group_key": f"g-{name}", "status": status,
            "fingerprint": fp, "starts_at": iso(starts), "ends_at": iso(ends) if ends is not None else None,
            "labels": labels, "annotations": {"summary": name}}


def vpn_cut_dump():
    host = dict(host="cloud-workload", path="tailscale", severity="critical", moni_state="down")
    vpn = dict(node="vpn-tunnel", severity="warning", moni_state="down")  # cloud.yml
    return [
        {"type": "dag", "dag": DAG},
        {"type": "window", "id": 7, "scenario": "vpn_tunnel_cut", "trial": 1,
         "started_at": iso(-60), "ended_at": iso(240)},
        {"type": "snapshot", "taken_at": T0 + 2, "series": EC2_CUT},
        event(3, "firing", "fp-host", "HostDown", 0, **host),
        event(18, "firing", "fp-vpn", "VpnTunnelDown", 15, **vpn),
        event(33, "firing", "fp-host", "HostDown", 0, **host),
        event(200, "resolved", "fp-host", "HostDown", 0, ends=195, **host),
        event(205, "resolved", "fp-vpn", "VpnTunnelDown", 15, ends=200, **vpn),
    ]


class ReplayTests(unittest.TestCase):
    def test_v2_first_card_names_the_tunnel(self):
        rows = replay.score(vpn_cut_dump(), replay.run(vpn_cut_dump(), "v2"), "v2")
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual((row["observed_roots"], row["roots_ok"], row["first_root_ok"], row["rings"]),
                         ("vpn-tunnel", 1, 1, 1))

    def test_without_e1_the_first_card_is_wrong_then_relocated(self):
        for variant in ("no-e1", "v1"):
            with self.subTest(variant=variant):
                row = replay.score(vpn_cut_dump(), replay.run(vpn_cut_dump(), variant), variant)[0]
                self.assertEqual((row["observed_roots"], row["roots_ok"], row["first_root_ok"]),
                                 ("vpn-tunnel", 1, 0))

    def test_variants_set_the_engine_switches(self):
        self.assertEqual(replay.VARIANTS["v1"], {"MONI_E1": False, "MONI_E3": False, "MONI_E4": False})
        self.assertEqual(set(replay.VARIANTS), {"v2", "no-e1", "no-e3", "no-e4", "v1"})

    def test_card_delay_is_measured_from_the_window_start(self):
        row = replay.score(vpn_cut_dump(), replay.run(vpn_cut_dump(), "v2"), "v2")[0]
        self.assertGreaterEqual(row["first_card_s"], 63)   # alert received 63 s after the window opened
        self.assertLessEqual(row["first_card_s"], 70)

    def test_dump_round_trips_through_a_file_and_the_cli(self):
        with tempfile.TemporaryDirectory() as tmp:
            dump = Path(tmp) / "d.jsonl"
            dump.write_text("\n".join(json.dumps(x, ensure_ascii=False) for x in vpn_cut_dump()) + "\n")
            out = Path(tmp) / "r.csv"
            code = replay.main(["run", "--in", str(dump), "--variants", "v2,v1", "--out", str(out)])
            self.assertEqual(code, 0)
            lines = out.read_text().splitlines()
            self.assertEqual(len(lines), 3)  # header + 2 variants
            self.assertIn("variant", lines[0])

    def test_postgres_time_text_is_read_on_python_3_10(self):
        dump = vpn_cut_dump()
        dump[3] = dict(dump[3], received_at="2026-12-14T03:23:45.74+00:00",
                       starts_at="2026-12-14T03:23:45.7+00:00")
        fixed = replay.normalize(dump)
        self.assertEqual(replay.parse_time(fixed[3]["received_at"]), replay.parse_time("2026-12-14T03:23:45.740Z"))
        self.assertEqual(replay.parse_time(fixed[3]["starts_at"]), replay.parse_time("2026-12-14T03:23:45.700Z"))

    def test_demo_windows_are_scored_by_their_demo_name(self):
        dump = [dict(x, scenario="vpn-cut") if x["type"] == "window" else x for x in vpn_cut_dump()]
        row = replay.score(dump, replay.run(dump, "v2"), "v2")[0]
        self.assertEqual((row["expected_roots"], row["roots_ok"]), ("vpn-tunnel", 1))
        demo = (ROOT / "demo.sh").read_text()
        for name in replay.DEMO_EXPECTED:
            self.assertRegex(demo, rf"\n  (\S+\|)*{name}(\|\S+)*\)\n")

    def test_a_snapshot_taken_just_after_the_receipt_is_used(self):
        """Live, the Engine takes the snapshot while it handles the alert: taken_at is a
        fraction of a second after received_at (lab 14/12 #197 replayed as v1)."""
        dump = [dict(x, taken_at=T0 + 3.4) if x["type"] == "snapshot" else x for x in vpn_cut_dump()]
        row = replay.score(dump, replay.run(dump, "v2"), "v2")[0]
        self.assertEqual(row["first_root_ok"], 1)

    def test_an_open_window_ends_where_the_next_one_starts(self):
        dump = vpn_cut_dump()
        dump[1] = dict(dump[1], ended_at=None)                    # demo stop never closed it
        dump.insert(2, {"type": "window", "id": 8, "scenario": "caddy-down", "trial": None,
                        "started_at": iso(1000), "ended_at": iso(1300)})
        host = dict(host="cloud-workload", service="cloud-ingress", path="public",
                    severity="critical", moni_state="down")
        dump += [event(1010, "firing", "fp-caddy", "ServiceHttpDown", 1005, **host),
                 event(1200, "resolved", "fp-caddy", "ServiceHttpDown", 1005, ends=1195, **host)]
        rows = {r["window_id"]: r for r in replay.score(dump, replay.run(dump, "v2"), "v2")}
        self.assertEqual(rows[7]["observed_roots"], "vpn-tunnel")
        self.assertEqual(rows[8]["observed_roots"], "cloud-ingress")

    def test_a_window_with_no_alert_in_the_dump_is_left_out(self):
        """Lab 14/12: window 84 (vpn-cut 09:26) began before the export range: scoring it
        would print a wrong 0, not 'not measured'."""
        dump = vpn_cut_dump()
        dump.insert(1, {"type": "window", "id": 5, "scenario": "vpn-cut", "trial": None,
                        "started_at": iso(-3000), "ended_at": iso(-2800)})
        ids = [r["window_id"] for r in replay.score(dump, replay.run(dump, "v2"), "v2")]
        self.assertEqual(ids, [7])

    def test_replay_does_not_touch_the_network(self):
        engine = replay.build_engine(vpn_cut_dump(), "v2", Path(tempfile.mkdtemp()) / "x.db")
        self.assertFalse(getattr(engine.notifier.telegram, "real", True))
        self.assertIsInstance(engine.evidence_probe, replay.ReplayProbe)


if __name__ == "__main__":
    unittest.main()


DAG_VM2 = {"nodes": [
    {"id": "workload-vm2", "kind": "vm"},
    {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
]}


def mem_then_db_dump():
    mem = dict(host="workload-vm2", job="node", severity="warning", moni_state="anomaly")
    db = dict(host="workload-vm2", service="postgres-exporter", severity="critical", moni_state="down")
    return [
        {"type": "dag", "dag": DAG_VM2},
        {"type": "window", "id": 9, "scenario": "w3_mem_then_db", "trial": 1,
         "started_at": iso(-5), "ended_at": iso(900)},
        event(200, "firing", "fp-mem", "HostHighMemory", 195, **mem),
        event(300, "firing", "fp-db", "WorkloadDatabaseDown", 295, **db),
        event(420, "resolved", "fp-db", "WorkloadDatabaseDown", 295, ends=415, **db),
        event(480, "resolved", "fp-mem", "HostHighMemory", 195, ends=475, **mem),
    ]


class PrecursorScoringTests(unittest.TestCase):
    """L51: E3's contribution is the 'Dấu hiệu từ trước' line; replay scores it, so that
    switching E3 off shows in the ablation table."""

    def test_v2_shows_the_precursor_and_no_e3_does_not(self):
        dump = mem_then_db_dump()
        v2 = replay.score(dump, replay.run(dump, "v2"), "v2")[0]
        off = replay.score(dump, replay.run(dump, "no-e3"), "no-e3")[0]
        self.assertEqual((v2["precursor_ok"], off["precursor_ok"]), (1, 0))
        self.assertIn("precursor_ok", replay.FIELDS)

    def test_a_scenario_without_a_precursor_rule_is_not_scored(self):
        row = replay.score(vpn_cut_dump(), replay.run(vpn_cut_dump(), "v2"), "v2")[0]
        self.assertEqual(row["precursor_ok"], replay.bench.NA)
