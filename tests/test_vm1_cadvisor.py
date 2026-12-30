"""L65: cAdvisor on VM1 so dashboard 05 (Container) can pick the monitoring host too.

VM1 runs ten containers (Prometheus, Engine, Grafana...). Without cAdvisor there,
the Container dashboard only lists workload-vm2 and a VM1 container eating its
mem_limit is invisible. EC2 stays without it (t4g.micro, 1 GB RAM, 2 containers).
"""

from pathlib import Path
import re
import unittest

import yaml

ROOT = Path(__file__).resolve().parents[1]
VM1 = ROOT / "deploy/vm1-monitoring/compose.yaml"
VM2 = ROOT / "deploy/vm2-workload/compose.yaml"
EC2 = ROOT / "deploy/ec2-cloud/compose.yaml"
PROMETHEUS = ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml"
COMPONENTS = ROOT / "docs/COMPONENTS.md"


def services(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))["services"]


class Vm1CadvisorTests(unittest.TestCase):
    def setUp(self):
        self.vm1 = services(VM1)
        self.vm2 = services(VM2)

    def test_vm1_runs_cadvisor_with_the_same_pinned_image_as_vm2(self):
        self.assertIn("cadvisor", self.vm1)
        self.assertEqual(self.vm1["cadvisor"]["image"], self.vm2["cadvisor"]["image"])
        self.assertIn("@sha256:", self.vm1["cadvisor"]["image"])

    def test_vm1_cadvisor_is_small_and_keeps_vm2_flags(self):
        cad = self.vm1["cadvisor"]
        self.assertEqual(cad["mem_limit"], "128m")
        self.assertIn("cpus", cad)
        self.assertEqual(cad["command"], self.vm2["cadvisor"]["command"])

    def test_vm1_cadvisor_is_not_published_on_any_interface(self):
        # Prometheus reaches it on the compose network; no port leaves the host.
        self.assertNotIn("ports", self.vm1["cadvisor"])

    def test_ec2_stays_without_cadvisor(self):
        self.assertNotIn("cadvisor", services(EC2))

    def test_prometheus_scrapes_vm1_cadvisor_as_monitoring_vm1(self):
        jobs = {j["job_name"]: j for j in yaml.safe_load(PROMETHEUS.read_text(encoding="utf-8"))["scrape_configs"]}
        cad = jobs["cadvisor"]
        self.assertTrue(cad.get("file_sd_configs"), "workload hosts still come from inventory")
        static = cad.get("static_configs") or []
        self.assertEqual(len(static), 1, static)
        self.assertEqual(static[0]["targets"], ["cadvisor:8080"])
        labels = static[0]["labels"]
        self.assertEqual(labels["host"], "monitoring-vm1")
        self.assertEqual(labels["target_id"], "cadvisor-monitoring-vm1")
        node_labels = jobs["node"]["static_configs"][0]["labels"]
        for key in ("environment", "site", "rack", "team"):
            self.assertEqual(labels[key], node_labels[key], key)

    def test_components_doc_no_longer_says_vm2_only(self):
        text = COMPONENTS.read_text(encoding="utf-8")
        row = next(line for line in text.splitlines() if line.startswith("| `cadvisor`"))
        self.assertNotIn("Chỉ đặt ở VM2", row)
        self.assertIn("VM1", row)


if __name__ == "__main__":
    unittest.main()
