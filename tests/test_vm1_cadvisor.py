"""L65: cAdvisor on VM1 so dashboard 05 (Container) can pick the monitoring host too.

VM1 runs ten containers (Prometheus, Engine, Grafana...). Without cAdvisor there,
the Container dashboard only lists workload-vm2 and a VM1 container eating its
mem_limit is invisible. EC2 stays without it (t4g.micro, 1 GB RAM, 2 containers).
"""

from pathlib import Path
import re
import unittest

# CI runs the stdlib only (no PyYAML), like the other tests here.
ROOT = Path(__file__).resolve().parents[1]
VM1 = ROOT / "deploy/vm1-monitoring/compose.yaml"
VM2 = ROOT / "deploy/vm2-workload/compose.yaml"
EC2 = ROOT / "deploy/ec2-cloud/compose.yaml"
PROMETHEUS = ROOT / "deploy/vm1-monitoring/prometheus/prometheus.yml"
COMPONENTS = ROOT / "docs/COMPONENTS.md"


def services(path: Path) -> dict:
    """Compose service name -> its block of text (2-space indent, as in the repo)."""
    body = path.read_text(encoding="utf-8").split("\nservices:\n", 1)[1]
    body = re.split(r"\n(?=\S)", body, maxsplit=1)[0]
    out = {}
    for m in re.finditer(r"^  ([A-Za-z0-9_.-]+):\n((?:(?:    .*)?\n)*)", body + "\n", re.M):
        out[m.group(1)] = m.group(2)
    return out


def value(block: str, key: str) -> str | None:
    m = re.search(rf"^    {key}: (.+)$", block, re.M)
    return m.group(1).strip().strip('"') if m else None


def command(block: str) -> list[str]:
    m = re.search(r"^    command:\n((?:      - .*\n)+)", block, re.M)
    return [line.strip()[2:] for line in m.group(1).splitlines()] if m else []


def job(name: str) -> str:
    text = PROMETHEUS.read_text(encoding="utf-8")
    m = re.search(rf"^  - job_name: {name}\n((?:(?:    .*)?\n)*?)(?=^  - job_name:|\Z)", text, re.M)
    return m.group(1)


class Vm1CadvisorTests(unittest.TestCase):
    def setUp(self):
        self.vm1 = services(VM1)
        self.vm2 = services(VM2)

    def test_vm1_runs_cadvisor_with_the_same_pinned_image_as_vm2(self):
        self.assertIn("cadvisor", self.vm1)
        image = value(self.vm1["cadvisor"], "image")
        self.assertEqual(image, value(self.vm2["cadvisor"], "image"))
        self.assertIn("@sha256:", image)

    def test_vm1_cadvisor_is_small_and_keeps_vm2_flags(self):
        cad = self.vm1["cadvisor"]
        self.assertEqual(value(cad, "mem_limit"), "128m")
        self.assertIsNotNone(value(cad, "cpus"))
        self.assertTrue(command(cad))
        self.assertEqual(command(cad), command(self.vm2["cadvisor"]))

    def test_vm1_cadvisor_is_not_published_on_any_interface(self):
        # Prometheus reaches it on the compose network; no port leaves the host.
        self.assertNotRegex(self.vm1["cadvisor"], re.compile(r"^    ports:", re.M))

    def test_ec2_stays_without_cadvisor(self):
        self.assertNotIn("cadvisor", services(EC2))

    def test_prometheus_scrapes_vm1_cadvisor_as_monitoring_vm1(self):
        cad = job("cadvisor")
        self.assertIn("file_sd_configs:", cad, "workload hosts still come from inventory")
        static = cad.split("static_configs:", 1)[1].split("file_sd_configs:", 1)[0]
        self.assertEqual(re.findall(r"^          - (\S+)$", static, re.M), ["cadvisor:8080"])
        labels = dict(re.findall(r"^          (\w+): (\S+)$", static, re.M))
        self.assertEqual(labels["host"], "monitoring-vm1")
        self.assertEqual(labels["target_id"], "cadvisor-monitoring-vm1")
        node_labels = dict(re.findall(r"^          (\w+): (\S+)$", job("node"), re.M))
        for key in ("environment", "site", "rack", "team"):
            self.assertEqual(labels[key], node_labels[key], key)

    def test_components_doc_no_longer_says_vm2_only(self):
        text = COMPONENTS.read_text(encoding="utf-8")
        row = next(line for line in text.splitlines() if line.startswith("| `cadvisor`"))
        self.assertNotIn("Chỉ đặt ở VM2", row)
        self.assertIn("VM1", row)


if __name__ == "__main__":
    unittest.main()
