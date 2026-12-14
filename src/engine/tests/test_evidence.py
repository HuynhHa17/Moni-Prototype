"""L32 · E1 (docs/rq2-protocol.md §5): blind signals vs evidence from raw metrics.

A "blind" alert (HostDown over ICMP, ExporterDown, TargetMissing, ProbeScrapeFailed) only
says "VM1 cannot see it". Raw `up`/`probe_success` series, taken as min/max over the last
30 s, say whether something else still sees the node alive, whether the observation
channel itself is dead, or whether every way to the node is dead."""
import pathlib
import sys
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core import dag as dagmod  # noqa: E402
from core import evidence as ev  # noqa: E402

LAB = dagmod.load_topology({"nodes": [
    {"id": "vpn-tunnel", "kind": "tunnel"},
    {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
    {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"], "aliases": ["caddy"]},
    {"id": "workload-vm2", "kind": "vm"},
    {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
    {"id": "cadvisor", "kind": "exporter", "depends_on": ["workload-vm2"]},
    {"id": "gpu-0", "kind": "service", "depends_on": ["workload-vm2"]},
]})


def node_of(labels):
    for key in ("node", "service", "host"):
        found = LAB.resolve(labels.get(key))
        if found:
            return found
    return None


def s(metric, lo, hi=None, **labels):
    return {"metric": metric, "labels": labels, "min": float(lo), "max": float(lo if hi is None else hi)}


VM2_ALIVE = [
    s("probe_success", 1, job="icmp", host="workload-vm2"),
    s("up", 1, job="node", host="workload-vm2"),
    s("up", 1, job="cadvisor", host="workload-vm2", service="cadvisor"),
    s("up", 1, job="postgres", host="workload-vm2", service="postgres-exporter"),
    s("up", 1, job="gpu", host="workload-vm2", service="gpu-0"),
    s("up", 1, job="icmp", host="workload-vm2"),          # blackbox scraped fine: says nothing
]
EC2_ALIVE = [
    s("probe_success", 1, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    s("up", 1, job="node", host="cloud-workload", path="tailscale"),
    s("probe_success", 1, job="icmp", host="cloud-workload", path="tailscale"),
    s("probe_success", 1, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
    s("up", 1, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    s("up", 1, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
]


def replace(series, changes):
    out = []
    for item in series:
        key = (item["metric"], item["labels"].get("job"), item["labels"].get("host"))
        out.append(dict(item, **changes[key]) if key in changes else item)
    return out


class BlindSignalTests(unittest.TestCase):
    def test_reachability_alerts_are_blind_and_service_failures_are_not(self):
        for name in ("HostDown", "ExporterDown", "TargetMissing", "ProbeScrapeFailed"):
            self.assertTrue(ev.is_blind({"alertname": name}), name)
        for name in ("WorkloadDatabaseDown", "ServiceHttpDown", "GpuLost", "VpnTunnelDown"):
            self.assertFalse(ev.is_blind({"alertname": name}), name)


class DecideTests(unittest.TestCase):
    def decide(self, node, series):
        return ev.decide(LAB, node_of, node, ev.Snapshot(taken_at=0.0, series=series))

    def test_vpn_cut_before_vpntunneldown_fires_blames_the_channel(self):
        cut = replace(EC2_ALIVE, {
            ("probe_success", "vpn-tunnel", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("up", "node", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("probe_success", "icmp", "cloud-workload"): {"min": 0.0, "max": 0.0},
        })
        verdict = self.decide("cloud-workload", cut)
        self.assertEqual((verdict.kind, verdict.observer), (ev.CHANNEL_DOWN, "vpn-tunnel"))
        self.assertIn("vpn-tunnel", verdict.note)

    def test_icmp_blocked_on_vm2_but_exporters_answer_means_alive(self):
        icmp_only = replace(VM2_ALIVE, {("probe_success", "icmp", "workload-vm2"): {"min": 0.0, "max": 0.0}})
        verdict = self.decide("workload-vm2", icmp_only)
        self.assertEqual(verdict.kind, ev.ALIVE)
        self.assertIn("node", verdict.note)

    def test_vm2_cut_off_on_every_path_is_down_even_with_only_blind_signals(self):
        dead = [dict(x, min=0.0, max=0.0) if x["labels"].get("job") != "icmp" or x["metric"] != "up" else x
                for x in VM2_ALIVE]
        self.assertEqual(self.decide("workload-vm2", dead).kind, ev.ALL_DEAD)

    def test_a_flapping_path_decides_nothing(self):
        flappy = replace(VM2_ALIVE, {
            ("probe_success", "icmp", "workload-vm2"): {"min": 0.0, "max": 0.0},
            ("up", "node", "workload-vm2"): {"min": 0.0, "max": 1.0},
            ("up", "cadvisor", "workload-vm2"): {"min": 0.0, "max": 1.0},
            ("up", "postgres", "workload-vm2"): {"min": 0.0, "max": 1.0},
            ("up", "gpu", "workload-vm2"): {"min": 0.0, "max": 1.0},
        })
        self.assertEqual(self.decide("workload-vm2", flappy).kind, ev.UNDECIDED)

    def test_a_dead_child_says_nothing_about_its_parent(self):
        # VPN cut AND Caddy down: the public probe is 0, but that is Caddy, not EC2.
        both = replace(EC2_ALIVE, {
            ("probe_success", "vpn-tunnel", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("up", "node", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("probe_success", "icmp", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("probe_success", "http", "cloud-workload"): {"min": 0.0, "max": 0.0},
        })
        verdict = self.decide("cloud-workload", both)
        self.assertEqual((verdict.kind, verdict.observer), (ev.CHANNEL_DOWN, "vpn-tunnel"))

    def test_paths_through_a_dead_channel_are_not_evidence_of_death(self):
        # Channel dead, own series only over Tailscale: never ALL_DEAD for EC2.
        cut = replace(EC2_ALIVE, {
            ("probe_success", "vpn-tunnel", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("up", "node", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("probe_success", "icmp", "cloud-workload"): {"min": 0.0, "max": 0.0},
            ("probe_success", "http", "cloud-workload"): {"min": 0.0, "max": 0.0},
        })
        self.assertNotEqual(self.decide("cloud-workload", cut).kind, ev.ALL_DEAD)

    def test_no_snapshot_decides_nothing(self):
        self.assertEqual(ev.decide(LAB, node_of, "workload-vm2", None).kind, ev.UNDECIDED)

    def test_a_snapshot_is_stale_after_45_seconds(self):
        snap = ev.Snapshot(taken_at=100.0, series=VM2_ALIVE)
        self.assertTrue(ev.fresh(snap, 145.0))
        self.assertFalse(ev.fresh(snap, 146.0))
        self.assertFalse(ev.fresh(None, 100.0))


class SnapshotJsonTests(unittest.TestCase):
    def test_round_trip(self):
        snap = ev.Snapshot(taken_at=12.5, series=VM2_ALIVE)
        self.assertEqual(ev.Snapshot.from_json(snap.to_json()), snap)


if __name__ == "__main__":
    unittest.main()
