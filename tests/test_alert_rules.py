import importlib.util
import json
from pathlib import Path
import re
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
RULES = sorted((ROOT / "deploy/vm1-monitoring/prometheus/rules").glob("*.yml"))
DASHBOARDS = sorted((ROOT / "deploy/vm1-monitoring/grafana/dashboards").glob("*.json"))
DASHBOARD_UIDS = {json.loads(p.read_text(encoding="utf-8"))["uid"] for p in DASHBOARDS}
CATALOG = (ROOT / "docs/alerts.md").read_text(encoding="utf-8")
REQUIRED = ("summary", "description", "action", "dashboard", "runbook")


def _load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def alerts():
    for path in RULES:
        name = None
        annotations = {}
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"\s*- alert: (\w+)", line)
            if match:
                if name:
                    yield name, annotations
                name, annotations = match.group(1), {}
                continue
            match = re.match(r"\s+(summary|description|action|dashboard|runbook): \"(.*)\"$", line)
            if name and match:
                annotations[match.group(1)] = match.group(2)
        if name:
            yield name, annotations


def rule_states():
    """alertname -> moni_state label (None when the rule declares none)."""
    states = {}
    for path in RULES:
        name = None
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"\s*- alert: (\w+)", line)
            if match:
                name = match.group(1)
                states[name] = None
                continue
            match = re.match(r"\s+moni_state: (\S+)\s*$", line)
            if name and match:
                states[name] = match.group(1)
    return states


def rule_types():
    """alertname -> type label (service | collection | noise)."""
    types = {}
    for path in RULES:
        name = None
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"\s*- alert: (\w+)", line)
            if match:
                name = match.group(1)
                types[name] = None
                continue
            match = re.match(r"\s+type: (\S+)\s*$", line)
            if name and match:
                types[name] = match.group(1)
    return types


def rule_node_literals():
    """(alertname, literal_node_value) pairs declared on any rule's ``node:`` label."""
    pairs = []
    for path in RULES:
        name = None
        for line in path.read_text(encoding="utf-8").splitlines():
            match = re.match(r"\s*- alert: (\w+)", line)
            if match:
                name = match.group(1)
                continue
            match = re.match(r"\s+node:\s*(.+?)\s*$", line)
            if not (name and match):
                continue
            raw = match.group(1).strip()
            if len(raw) >= 2 and raw[0] in ("'", '"') and raw[-1] == raw[0]:
                raw = raw[1:-1]
            # Strip Go template directives {{ ... }} to extract every literal branch output.
            parts = [part.strip() for part in re.split(r"\{\{.*?\}\}", raw) if part.strip()]
            for part in parts:
                pairs.append((name, part))
    return pairs


class AlertContentTests(unittest.TestCase):
    def test_rules_are_found(self):
        self.assertGreaterEqual(len(list(alerts())), 10)

    def test_every_alert_has_actionable_content(self):
        for name, annotations in alerts():
            with self.subTest(alert=name):
                self.assertEqual(sorted(annotations), sorted(REQUIRED))

    def test_runbook_points_to_catalog_section(self):
        for name, annotations in alerts():
            with self.subTest(alert=name):
                self.assertEqual(annotations["runbook"], f"docs/alerts.md#{name.lower()}")
                self.assertIn(f"\n## {name}\n", CATALOG)

    def test_dashboard_link_points_to_existing_dashboard_uid(self):
        self.assertTrue(DASHBOARD_UIDS, "No provisioned Grafana dashboards found")
        for name, annotations in alerts():
            with self.subTest(alert=name):
                match = re.match(r"^/d/([A-Za-z0-9_-]+)/", annotations["dashboard"])
                self.assertIsNotNone(match, annotations["dashboard"])
                self.assertIn(match.group(1), DASHBOARD_UIDS, annotations["dashboard"])

    def test_content_has_no_fixed_address(self):
        address = re.compile(r"\b\d{1,3}(\.\d{1,3}){3}\b|https?://")
        for name, annotations in alerts():
            with self.subTest(alert=name):
                for value in annotations.values():
                    self.assertIsNone(address.search(value), value)


class EngineStateLabelTests(unittest.TestCase):
    """COR-04: every rule tells the Correlation Engine what kind of signal it is.

    down = outage, unknown = measurement lost, buffering = on reserve,
    anomaly = abnormal but not an outage (never propagated through the DAG).
    The Engine treats a missing label as down, so a rule that forgets it would
    report an outage; this test makes forgetting impossible.
    """

    # Never correlated: Watchdog is a heartbeat, Engine* go to telegram-direct.
    EXEMPT = {"Watchdog", "EngineDown", "EngineLagging", "EngineFailOpenRelay"}
    OUTAGES = {"HostDown", "ContainerDown", "ServiceHttpDown", "VpnTunnelDown",
               "WorkloadDatabaseDown", "CloudVmStatusCheckFailed",
               "UpsOutputLost", "PduNoOutput", "ServerPowerOff", "MainsPowerLost",
               "ServerNetworkLinkDown"}
    LOST_MEASUREMENT = {"ExporterDown", "ScrapePathLost", "ProbeScrapeFailed", "TargetMissing", "DcTelemetryMissing",
                        "SwitchUnreachable", "ExternalDeadmanDown"}
    BUFFERING = {"UpsOnBattery", "UpsBatteryLow"}
    ANOMALIES = {"HostHighCpu", "LogIngestionStopped", "HostHighMemory", "HostRebooted", "FilesystemAlmostFull", "FilesystemInodesAlmostFull",
                 "ContainerHighMemory", "ServiceSloFastBurn", "ServiceSloSlowBurn",
                 "CpuUsageAnomaly", "HttpTrafficAnomaly", "HttpLatencyAnomaly",
                 "BackupStale", "CloudCpuStealHigh", "CloudCpuCreditsLow",
                 "ServerPsuRedundancyLost",
                 "RackTempHigh", "RackHumidityOutOfRange", "GpuOverheat", "GpuEccErrors", "SwitchPortDown",
                 "PrometheusConfigReloadFailed", "PrometheusRuleEvaluationFailures",
                 "AlertmanagerNotificationFailed", "PrometheusTSDBNearCap"}

    def test_every_correlated_rule_declares_a_valid_state(self):
        for name, state in rule_states().items():
            if name in self.EXEMPT:
                continue
            with self.subTest(alert=name):
                self.assertIn(state, {"down", "unknown", "buffering", "anomaly"})

    def test_states_match_the_meaning_of_each_rule(self):
        states = rule_states()
        for group, expected in ((self.OUTAGES, "down"), (self.LOST_MEASUREMENT, "unknown"),
                                (self.BUFFERING, "buffering"), (self.ANOMALIES, "anomaly")):
            for name in group:
                with self.subTest(alert=name):
                    self.assertEqual(states.get(name), expected)

    def test_every_rule_declares_type_classification_and_runbook_table_documents_it(self):
        """MON-02: every alert (except EngineFailOpenRelay which inherits relayed labels) carries type=service|collection|noise."""
        types = rule_types()
        for name, rtype in types.items():
            if name == "EngineFailOpenRelay":
                continue
            with self.subTest(alert=name):
                self.assertIn(rtype, {"service", "collection", "noise"}, f"{name} missing valid type label")
        self.assertEqual(types.get("ScrapePathLost"), "collection")
        self.assertIn("| Cảnh báo | Loại (`type`) |", CATALOG)


class InventoryTopologyContractTests(unittest.TestCase):
    """COR-05: every host, service, expected container and rule ``node`` label
    must resolve to a node (by id or alias) in ``topology.nodes``.

    CLN-06: checked on the simulated inventory, a superset of the default one
    (the default one is checked by the same test for its own hosts below)."""

    INVENTORY = "deploy/inventories/inventory.sim.example.yml"

    @classmethod
    def setUpClass(cls):
        cls.render = _load_module("moni_render_targets", ROOT / "src/tools/render_targets.py")
        cls.dagmod = _load_module("moni_webhook_dag", ROOT / "src/engine/core/dag.py")
        cls.inventory = cls.render.read_inventory(ROOT / cls.INVENTORY)
        for host in cls.inventory.get("hosts", []):
            if host.get("address") == "CHANGE_ME":
                host["address"] = "192.0.2.10"
        cls.dag = cls.dagmod.load_topology(cls.inventory["topology"])

    def test_inventory_hosts_services_and_containers_exist_in_dag(self):
        rendered = self.render.build_targets_from_inventory(self.inventory)
        for key, items in rendered.items():
            if not key.endswith(".json"):
                continue
            for group in items:
                labels = group.get("labels", {})
                host_name = labels.get("host")
                service_name = labels.get("service")
                with self.subTest(target=key, labels=labels):
                    if host_name:
                        self.assertIsNotNone(self.dag.resolve(host_name),
                                             f"host {host_name!r} missing from topology.nodes")
                    if service_name:
                        self.assertIsNotNone(self.dag.resolve(service_name),
                                             f"service {service_name!r} missing from topology.nodes")
        for host_entry in self.inventory.get("hosts", []):
            host_name = host_entry["host"]
            self.assertIsNotNone(self.dag.resolve(host_name),
                                 f"host {host_name!r} missing from topology.nodes")
            for ctn in host_entry.get("expected_containers", []):
                with self.subTest(host=host_name, container=ctn):
                    self.assertIsNotNone(self.dag.resolve(ctn["service"]),
                                         f"container service {ctn['service']!r} missing from topology.nodes")

    def test_rule_node_labels_resolve_in_dag(self):
        pairs = rule_node_literals()
        self.assertTrue(pairs, "Expected at least ExporterDown to declare a node label")
        for alertname, literal in pairs:
            with self.subTest(alert=alertname, node=literal):
                self.assertIsNotNone(self.dag.resolve(literal),
                                     f"rule {alertname} emits node={literal!r} not in topology.nodes")


class DefaultInventoryTopologyContractTests(InventoryTopologyContractTests):
    """The default inventory (no simulated DC) is consistent on its own hosts."""

    INVENTORY = "deploy/inventories/inventory.example.yml"

    def test_rule_node_labels_resolve_in_dag(self):
        self.skipTest("node=mains belongs to the simulated DC rules; checked on the sim inventory")


if __name__ == "__main__":
    unittest.main()
