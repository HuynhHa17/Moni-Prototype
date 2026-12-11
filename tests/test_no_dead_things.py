"""Allow-list of running components (RULES L5): docs/COMPONENTS.md is the source of truth.

Every compose service of the three machines, every Prometheus job, every DAG node of the
reference inventory and every ``service`` label written in a rule must be listed in
docs/COMPONENTS.md. A component that is added without a row, or a row that outlives its
component, shows up here instead of in the lab.
"""

from __future__ import annotations

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
COMPONENTS = ROOT / "docs" / "COMPONENTS.md"
COMPOSE_FILES = (
    "deploy/vm1-monitoring/compose.yaml",
    "deploy/vm2-workload/compose.yaml",
    "deploy/ec2-cloud/compose.yaml",
)
PROMETHEUS = ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml"
RULES_DIR = ROOT / "deploy/vm1-monitoring/prometheus/rules"
INVENTORY = ROOT / "deploy/inventories/inventory.example.yml"


def compose_services(path: Path) -> set[str]:
    names: set[str] = set()
    in_services = False
    for line in path.read_text(encoding="utf-8").splitlines():
        if re.match(r"^\S", line):
            in_services = line.startswith("services:")
            continue
        m = re.match(r"^  ([A-Za-z0-9_.-]+):\s*$", line)
        if in_services and m:
            names.add(m.group(1))
    return names


def prometheus_jobs() -> set[str]:
    text = PROMETHEUS.read_text(encoding="utf-8")
    return set(re.findall(r"^\s*-\s*job_name:\s*[\"']?([A-Za-z0-9_.-]+)", text, re.M))


def topology_nodes() -> set[str]:
    text = INVENTORY.read_text(encoding="utf-8")
    topo = text[text.index("\ntopology:"):]
    return set(re.findall(r"^\s+- id:\s*[\"']?([A-Za-z0-9_.-]+)", topo, re.M))


def rule_service_labels() -> set[str]:
    """Literal ``service: x`` labels and ``service="x"`` selectors; templated values are skipped."""
    found: set[str] = set()
    for path in sorted(RULES_DIR.glob("*.yml")):
        for line in path.read_text(encoding="utf-8").splitlines():
            if line.lstrip().startswith("#"):
                continue
            for value in re.findall(r"^\s*service:\s*[\"']?([^\"'\s#]+)", line):
                found.add(value)
            for value in re.findall(r"service=~?\"([^\"]+)\"", line):
                found.update(v for v in value.split("|") if v)
    return {v for v in found if "{{" not in v and "$" not in v}


def listed_components() -> set[str]:
    """Backticked names in the first column of every table row of COMPONENTS.md."""
    names: set[str] = set()
    for line in COMPONENTS.read_text(encoding="utf-8").splitlines():
        if not line.startswith("|") or line.startswith("|---"):
            continue
        first = line.split("|")[1]
        names.update(re.findall(r"`([^`]+)`", first))
    return names


class ComponentsAllowListTests(unittest.TestCase):
    def setUp(self):
        self.assertTrue(COMPONENTS.is_file(), "docs/COMPONENTS.md is the allow-list (RULES L5)")
        self.listed = listed_components()

    def assert_listed(self, kind: str, names: set[str]):
        self.assertTrue(names, f"no {kind} found: the parser is broken")
        missing = sorted(names - self.listed)
        self.assertEqual(missing, [], f"{kind} missing from docs/COMPONENTS.md")

    def test_every_compose_service_is_listed(self):
        for rel in COMPOSE_FILES:
            with self.subTest(compose=rel):
                self.assert_listed(f"service of {rel}", compose_services(ROOT / rel))

    def test_every_prometheus_job_is_listed(self):
        self.assert_listed("job_name", prometheus_jobs())

    def test_every_topology_node_is_listed(self):
        self.assert_listed("topology node", topology_nodes())

    def test_every_rule_service_label_is_listed(self):
        self.assert_listed("rule service label", rule_service_labels())


if __name__ == "__main__":
    unittest.main()
