"""LOG-04: every card carries a "Log" link to the moni-logs dashboard."""

import os
import pathlib
import sys
import unittest
import urllib.parse
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core.clock import parse_time  # noqa: E402
from delivery.notifier import LOG_HOST_NODES, LOG_SERVICE_OF, log_link, render_card  # noqa: E402

BASE = "http://100.64.0.30:3000"
T0 = "2026-12-11T08:00:00Z"
FROM_MS = str(int((parse_time(T0) - 300) * 1000))


def card(root, impacted=(), **extra):
    c = {"incident_id": 7, "root_cause": root, "severity": "critical", "status": "open",
         "blast_radius": {"impacted": list(impacted)}, "alerts": ["X"], "t0": T0, "dag_version": "v1"}
    c.update(extra)
    return c


def params(url):
    parsed = urllib.parse.urlsplit(url)
    return parsed.path, urllib.parse.parse_qsl(parsed.query)


class LogLinkTests(unittest.TestCase):
    def test_service_root_lists_root_and_impacted_services(self):
        path, q = params(log_link(card("workload-db", ["catalog-api", "order-api"]), BASE))
        self.assertEqual(path, "/d/moni-logs/logs")
        self.assertEqual(q, [("var-service", "postgres"), ("var-service", "catalog-api"),
                             ("var-service", "order-api"), ("from", FROM_MS), ("to", "now")])

    def test_host_root_filters_by_host(self):
        _, q = params(log_link(card("workload-vm2", ["workload-db", "pg-backup"]), BASE))
        self.assertEqual(q, [("var-host", "workload-vm2"), ("from", FROM_MS), ("to", "now")])
        _, q = params(log_link(card("cloud-workload", ["catalog-api"]), BASE))
        self.assertEqual(q[0], ("var-host", "cloud-workload"))

    def test_vpn_tunnel_root_opens_ec2_side(self):
        _, q = params(log_link(card("vpn-tunnel", ["catalog-api", "order-api"]), BASE))
        self.assertEqual(q, [("var-host", "cloud-workload"), ("from", FROM_MS), ("to", "now")])

    def test_anomaly_card_uses_its_place(self):
        _, q = params(log_link(card("anomaly:payment-mock", kind="anomaly"), BASE))
        self.assertEqual(q[0], ("var-service", "payment-mock"))

    def test_no_link_without_grafana_url_or_for_unmapped_alert(self):
        self.assertIsNone(log_link(card("catalog-api"), ""))
        self.assertIsNone(log_link(card("alert:abc123"), BASE))
        self.assertIsNone(log_link(card("catalog-api", t0="?"), BASE))

    def test_rendered_cards_show_link_only_when_configured(self):
        with mock.patch.dict(os.environ, {"GRAFANA_URL": BASE + "/"}):
            text = render_card(card("catalog-api"))
            anomaly = render_card(card("anomaly:order-api", kind="anomaly", severity="warning"))
        self.assertIn(f"• Log: {BASE}/d/moni-logs/logs?var-service=catalog-api&from={FROM_MS}&to=now", text)
        self.assertIn("• Log: ", anomaly)
        with mock.patch.dict(os.environ, {"GRAFANA_URL": ""}):
            self.assertNotIn("• Log:", render_card(card("catalog-api")))


REPO = pathlib.Path(__file__).resolve().parents[3]
# Topology nodes that have no container of their own (none today); list them here with a reason.
NO_CONTAINER: set = set()


def compose_services() -> set:
    import re
    names = set()
    for path in (REPO / "deploy").rglob("compose.yaml"):
        text = path.read_text(encoding="utf-8")
        block = text.split("\nservices:\n", 1)[1]
        block = re.split(r"\n(?=\S)", block, maxsplit=1)[0]
        names.update(re.findall(r"^  ([A-Za-z0-9_-]+):\s*$", block, re.M))
    return names


def topology_nodes() -> list:
    import re
    text = (REPO / "deploy/inventories/inventory.example.yml").read_text(encoding="utf-8")
    topo = text.split("\ntopology:", 1)[1]
    return re.findall(r"^\s+- id: ([A-Za-z0-9_-]+)\s*$", topo, re.M)


class LogServiceNamesTests(unittest.TestCase):
    """The Loki label service is the compose service name; a DAG node must map to one."""

    def test_every_service_node_links_to_a_real_compose_service(self):
        services = compose_services()
        nodes = topology_nodes()
        self.assertIn("gpu-0", nodes)
        for node in nodes:
            if node in LOG_HOST_NODES or node in NO_CONTAINER:
                continue
            with self.subTest(node=node):
                self.assertIn(LOG_SERVICE_OF.get(node, node), services)

    def test_gpu_card_links_to_gpu_sim_logs(self):
        _, q = params(log_link(card("gpu-0"), BASE))
        self.assertIn(("var-service", "gpu-sim"), q)


if __name__ == "__main__":
    unittest.main()
