import json
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
RULES = sorted((ROOT / "monitoring/prometheus/rules").glob("*.yml"))
DASHBOARDS = sorted((ROOT / "monitoring/grafana/dashboards").glob("*.json"))
DASHBOARD_UIDS = {json.loads(p.read_text(encoding="utf-8"))["uid"] for p in DASHBOARDS}
CATALOG = (ROOT / "docs/alerts.md").read_text(encoding="utf-8")
REQUIRED = ("summary", "description", "action", "dashboard", "runbook")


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


if __name__ == "__main__":
    unittest.main()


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


class EngineStateLabelTests(unittest.TestCase):
    """COR-04: every rule tells the Correlation Engine what kind of signal it is.

    down = outage, unknown = measurement lost, buffering = on reserve,
    anomaly = abnormal but not an outage (never propagated through the DAG).
    The Engine treats a missing label as down, so a rule that forgets it would
    report an outage; this test makes forgetting impossible.
    """

    # Never correlated: Watchdog is a heartbeat, Engine* go to telegram-direct.
    EXEMPT = {"Watchdog", "EngineDown", "EngineLagging", "EngineFailOpen"}
    OUTAGES = {"HostDown", "ContainerDown", "ServiceHttpDown"}
    LOST_MEASUREMENT = {"ExporterDown", "ProbeScrapeFailed", "TargetMissing"}
    ANOMALIES = {"HostHighCpu", "HostHighMemory", "FilesystemAlmostFull", "FilesystemInodesAlmostFull",
                 "ContainerHighMemory", "ServiceSloFastBurn", "ServiceSloSlowBurn",
                 "CpuUsageAnomaly", "HttpTrafficAnomaly", "HttpLatencyAnomaly"}

    def test_every_correlated_rule_declares_a_valid_state(self):
        for name, state in rule_states().items():
            if name in self.EXEMPT:
                continue
            with self.subTest(alert=name):
                self.assertIn(state, {"down", "unknown", "buffering", "anomaly"})

    def test_states_match_the_meaning_of_each_rule(self):
        states = rule_states()
        for group, expected in ((self.OUTAGES, "down"), (self.LOST_MEASUREMENT, "unknown"),
                                (self.ANOMALIES, "anomaly")):
            for name in group:
                with self.subTest(alert=name):
                    self.assertEqual(states.get(name), expected)
