import importlib.util
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("render_targets", ROOT / "src/tools/render_targets.py")
render = importlib.util.module_from_spec(spec)
spec.loader.exec_module(render)


PROBE = [{"service": "svc-a", "port": "8080", "path": "/app/readyz"}]


class TargetRenderingTests(unittest.TestCase):
    def test_host_uses_own_address_and_standard_labels(self):
        result = render.build_targets_from_inventory({"hosts": [{
            "host": "alice-workload", "address": "192.0.2.21", "profiles": ["node", "http"],
            "http_probes": [{"service": "svc-a", "port": "8181", "path": "/app/readyz"}],
        }]})
        self.assertEqual(result["node.json"], [{
            "targets": ["192.0.2.21:9100"],
            "labels": {
                "host": "alice-workload",
                "environment": "lab",
                "site": "onprem-lab",
                "rack": "rack-01",
                "team": "infra",
                "target_id": "node-alice-workload",
            },
        }])
        self.assertEqual(result["http.json"][0]["targets"], ["http://192.0.2.21:8181/app/readyz"])
        self.assertEqual(result["http.json"][0]["labels"]["target_id"], "http-alice-workload-svc-a")

    def test_http_profile_requires_explicit_probes(self):
        with self.assertRaises(ValueError):
            render.build_targets_from_inventory({"hosts": [{"host": "h", "address": "192.0.2.21", "profiles": ["http"]}]})

    def test_integration_lab_keeps_separate_hosts(self):
        result = render.build_targets_from_inventory({
            "hosts": [
                {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["node", "http", "cadvisor"], "http_probes": PROBE},
                {"host": "cloud-vm1", "address": "192.0.2.22", "profiles": ["node", "http", "cadvisor"], "http_probes": PROBE},
            ]
        })
        self.assertEqual([entry["labels"]["host"] for entry in result["node.json"]], ["workload-vm2", "cloud-vm1"])
        self.assertEqual(len(result["http.json"]), 2)

    def test_inventory_lists_every_expected_target_with_target_id(self):
        result = render.build_targets_from_inventory({
            "hosts": [
                {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["node", "http", "cadvisor"], "http_probes": PROBE},
                {"host": "cloud-vm1", "address": "192.0.2.22", "profiles": ["node", "http", "cadvisor"], "http_probes": PROBE},
            ]
        })
        rules = result["expected.rules.yml"]["groups"][0]["rules"]
        expected = {(rule["labels"]["job"], rule["labels"]["host"]) for rule in rules}
        self.assertEqual(expected, {(job, host) for job in ("node", "http", "cadvisor")
                                    for host in ("workload-vm2", "cloud-vm1")})
        for rule in rules:
            self.assertEqual(rule["record"], "moni:target_expected")
            self.assertEqual(rule["expr"], "vector(1)")
            self.assertIn("target_id", rule["labels"])
            self.assertIn("site", rule["labels"])
            self.assertIn("rack", rule["labels"])
            self.assertIn("team", rule["labels"])
        self.assertNotIn("192.0.2", json.dumps(result["expected.rules.yml"]))

    def test_inventory_renders_expected_compose_services_without_ip_addresses(self):
        inventory = {
            "hosts": [{
                "host": "workload-vm2",
                "address": "192.0.2.21",
                "profiles": ["cadvisor"],
                "expected_containers": [
                    {"project": "moni-workload", "service": "postgres"},
                    {"project": "moni-workload", "service": "cadvisor"},
                ],
            }],
        }

        result = render.build_targets_from_inventory(inventory)
        expected = [rule for rule in result["expected.rules.yml"]["groups"][0]["rules"]
                    if rule["record"] == "moni:container_expected"]

        self.assertEqual(len(expected), 2)
        self.assertEqual(
            expected[0]["labels"],
            {
                "host": "workload-vm2",
                "environment": "lab",
                "site": "onprem-lab",
                "rack": "rack-01",
                "team": "infra",
                "container_label_com_docker_compose_project": "moni-workload",
                "container_label_com_docker_compose_service": "postgres",
            },
        )
        self.assertEqual(expected[0]["expr"], "vector(1)")
        self.assertNotIn("192.0.2", json.dumps(expected))

    def test_l58_alloy_profile_renders_a_scrape_target_per_host(self):
        result = render.build_targets_from_inventory({"hosts": [
            {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["node", "alloy"]},
            {"host": "cloud-workload", "address": "192.0.2.22", "profiles": ["node", "alloy"], "alloy_port": 12399},
        ]})
        self.assertEqual([g["targets"] for g in result["alloy.json"]],
                         [["192.0.2.21:12345"], ["192.0.2.22:12399"]])
        self.assertEqual([g["labels"]["target_id"] for g in result["alloy.json"]],
                         ["alloy-workload-vm2", "alloy-cloud-workload"])
        expected = [r["labels"] for r in result["expected.rules.yml"]["groups"][0]["rules"]
                    if r["record"] == "moni:target_expected" and r["labels"]["job"] == "alloy"]
        self.assertEqual(len(expected), 2)

    def test_gpu_profile_renders_one_expected_gpu_per_gpu_count(self):
        """L3: GpuLost compares against the inventory, not a 10-minute memory."""
        def gpus(entry):
            result = render.build_targets_from_inventory({"hosts": [entry]})
            return [rule for rule in result["expected.rules.yml"]["groups"][0]["rules"]
                    if rule["record"] == "moni:gpu_expected"]

        base = {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["gpu"]}
        default = gpus(base)
        self.assertEqual([r["labels"] for r in default],
                         [{"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}])
        self.assertEqual(default[0]["expr"], "vector(1)")
        two = gpus({**base, "gpu_count": 2})
        self.assertEqual([(r["labels"]["gpu"], r["labels"]["service"]) for r in two],
                         [("0", "gpu-0"), ("1", "gpu-1")])
        self.assertEqual(gpus({**base, "profiles": ["node"]}), [])
        with self.assertRaises(ValueError):
            gpus({**base, "gpu_count": 0})

    def test_expected_containers_require_cadvisor_and_unique_valid_services(self):
        base_host = {
            "host": "workload-vm2",
            "address": "192.0.2.21",
            "profiles": ["cadvisor"],
            "expected_containers": [{"project": "moni-workload", "service": "postgres"}],
        }
        cases = [
            {**base_host, "profiles": ["node"]},
            {**base_host, "expected_containers": [
                {"project": "moni-workload", "service": "postgres"},
                {"project": "moni-workload", "service": "postgres"},
            ]},
            {**base_host, "expected_containers": [{"project": "moni-workload", "service": "bad service"}]},
        ]
        for host in cases:
            with self.subTest(host=host), self.assertRaises(ValueError):
                render.build_targets_from_inventory({"hosts": [host]})

    def test_inventory_yaml_supports_profiles_and_multiple_http_probes(self):
        yaml_text = """
environment: staging
defaults:
  site: onprem-lab
  rack: rack-01
  team: infra
hosts:
  - host: workload-vm2
    address: 192.0.2.21
    team: app
    profiles: [node, http, cadvisor, gpu]
    cadvisor_port: 8081
    gpu_port: 9400
    expected_containers:
      - project: moni-workload
        service: postgres
      - project: moni-workload
        service: cadvisor
    http_probes:
      - service: svc-a
        port: 8080
        path: /app/livez
      - service: svc-b
        port: 8080
        path: /app-b/readyz
        module: http_ingress
"""
        with tempfile.TemporaryDirectory() as directory:
            inv_path = Path(directory) / "inventory.yml"
            inv_path.write_text(yaml_text, encoding="utf-8")
            result = render.build_targets_from_inventory(render.read_inventory(inv_path))
        self.assertEqual(len(result["node.json"]), 1)
        self.assertEqual([item["labels"]["target_id"] for item in result["http.json"]],
                         ["http-workload-vm2-svc-a", "http-workload-vm2-svc-b"])
        self.assertEqual([p["labels"]["module"] for p in result["http.json"]], ["http_workload", "http_ingress"])
        expected_containers = [
            rule for rule in result["expected.rules.yml"]["groups"][0]["rules"]
            if rule["record"] == "moni:container_expected"
        ]
        self.assertEqual(
            [rule["labels"]["container_label_com_docker_compose_service"] for rule in expected_containers],
            ["postgres", "cadvisor"],
        )
        self.assertEqual(result["gpu.json"][0]["targets"], ["192.0.2.21:9400"])
        self.assertEqual(result["gpu.json"][0]["labels"]["target_id"], "gpu-workload-vm2")
        self.assertNotIn("192.0.2", json.dumps(result["expected.rules.yml"]))

    def test_unknown_profile_is_rejected(self):
        for profile in ("not-a-profile", "HTTP"):
            with self.subTest(profile=profile), self.assertRaises(ValueError):
                render.build_targets_from_inventory({"hosts": [{"host": "h", "address": "192.0.2.21", "profiles": [profile]}]})

    def test_cadvisor_target_uses_own_port(self):
        host = {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["http", "cadvisor"],
                "cadvisor_port": "8090", "http_probes": PROBE}
        result = render.build_targets_from_inventory({"hosts": [host]})
        self.assertEqual(result["cadvisor.json"][0]["targets"], ["192.0.2.21:8090"])
        self.assertEqual(result["cadvisor.json"][0]["labels"]["target_id"], "cadvisor-workload-vm2")
        with self.assertRaises(ValueError):
            render.build_targets_from_inventory({"hosts": [{**host, "cadvisor_port": "8080"}]})

    def test_ipv6_authority(self):
        result = render.build_targets_from_inventory({"hosts": [
            {"host": "v6", "address": "2001:db8::21", "profiles": ["http"], "http_probes": PROBE}]})
        self.assertEqual(result["http.json"][0]["targets"], ["http://[2001:db8::21]:8080/app/readyz"])

    def test_invalid_inventory_rejected(self):
        for host in ({"host": "h", "address": "CHANGE_ME"}, {"host": "h", "address": "127.0.0.1"},
                     {"host": "h", "address": "192.0.2.21", "profiles": ["node"], "node_port": "65536"},
                     {"host": "bad host", "address": "192.0.2.21"}):
            with self.subTest(host=host), self.assertRaises(ValueError):
                render.build_targets_from_inventory({"hosts": [host]})
        for hosts in (
            [{"host": "workload-vm2", "address": "192.0.2.21"}, {"host": "cloud-vm1", "address": "192.0.2.21"}],
            [{"host": "workload-vm2", "address": "192.0.2.21"}, {"host": "workload-vm2", "address": "192.0.2.22"}],
        ):
            with self.subTest(hosts=hosts), self.assertRaises(ValueError):
                render.build_targets_from_inventory({"hosts": hosts})

    def test_cli_does_not_replace_valid_targets_on_bad_input(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            inv = path / "inventory.yml"
            output = path / "targets"
            inv.write_text("hosts:\n  - host: workload-vm2\n    address: 192.0.2.21\n", encoding="utf-8")
            command = [sys.executable, str(ROOT / "src/tools/render_targets.py"), "--inventory-file", str(inv),
                       "--output-dir", str(output), "--dag-output", str(path / "dag.json")]
            good = subprocess.run(command, capture_output=True, text=True)
            self.assertEqual(good.returncode, 0, good.stderr)
            previous = {file.name: file.read_bytes() for file in output.iterdir()}
            self.assertEqual(len(json.loads(previous["node.json"])), 1)
            inv.write_text("hosts:\n  - host: workload-vm2\n    address: CHANGE_ME\n", encoding="utf-8")
            bad = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(bad.returncode, 0)
            self.assertEqual(previous, {file.name: file.read_bytes() for file in output.iterdir()})

    def test_icmp_reachability_target_uses_bare_ip_and_registers_expected_target(self):
        inventory = {
            "hosts": [
                {"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["node", "icmp"]},
                {"host": "ipv6-vm", "address": "2001:db8::22", "profiles": ["icmp"]},
            ],
        }
        result = render.build_targets_from_inventory(inventory)
        self.assertEqual([item["targets"][0] for item in result["icmp.json"]], ["192.0.2.21", "2001:db8::22"])
        self.assertEqual(result["icmp.json"][0]["labels"]["target_id"], "icmp-workload-vm2")
        jobs = {(r["labels"]["job"], r["labels"]["host"]) for r in result["expected.rules.yml"]["groups"][0]["rules"]}
        self.assertIn(("icmp", "workload-vm2"), jobs)
        self.assertIn(("icmp", "ipv6-vm"), jobs)

    def test_postgres_profile_renders_postgres_json(self):
        inventory = {"hosts": [{"host": "workload-vm2", "address": "192.0.2.21", "profiles": ["node", "postgres"]}]}
        result = render.build_targets_from_inventory(inventory)
        self.assertEqual(result["postgres.json"][0]["targets"], ["192.0.2.21:9187"])
        self.assertEqual(result["postgres.json"][0]["labels"]["service"], "postgres")

    def test_optional_path_label_propagates_to_targets_and_expected_rules(self):
        inventory = {
            "hosts": [{
                "host": "cloud-workload",
                "address": "100.64.0.10",
                "site": "cloud-trial",
                "rack": "cloud",
                "team": "infra",
                "path": "tailscale",
                "profiles": ["node", "icmp"],
            }],
        }
        result = render.build_targets_from_inventory(inventory)
        self.assertEqual(result["node.json"][0]["labels"]["path"], "tailscale")
        self.assertEqual(result["icmp.json"][0]["labels"]["path"], "tailscale")
        for rule in result["expected.rules.yml"]["groups"][0]["rules"]:
            self.assertEqual(rule["labels"]["path"], "tailscale")


def nodes_by_id(dag: dict) -> dict:
    return {node["id"]: node for node in dag["nodes"]}


class TopologyRenderingTests(unittest.TestCase):
    """The optional topology: block compiles to .runtime/dag.json (spec v12, 5.1)."""

    def example_inventory(self, directory: Path, name: str = "inventory.example.yml") -> Path:
        text = (ROOT / "deploy/inventories" / name).read_text(encoding="utf-8").replace("CHANGE_ME", "192.0.2.21")
        path = directory / "inventory.yml"
        path.write_text(text, encoding="utf-8")
        return path

    def run_cli(self, inventory: Path, directory: Path):
        command = [sys.executable, str(ROOT / "src/tools/render_targets.py"),
                   "--inventory-file", str(inventory),
                   "--output-dir", str(directory / "targets"),
                   "--dag-output", str(directory / "dag.json")]
        return subprocess.run(command, capture_output=True, text=True)

    def compile(self, name: str):
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            result = self.run_cli(self.example_inventory(directory, name), directory)
            self.assertEqual(result.returncode, 0, result.stderr)
            dag = json.loads((directory / "dag.json").read_text(encoding="utf-8"))
            targets = sorted(p.name for p in (directory / "targets").iterdir())
        self.assertRegex(dag["dag_version"], r"^[0-9a-f]{12}$")
        return dag, targets

    def test_example_inventory_has_the_gpu(self):
        """Part B: the GPU tier is one simulated GPU (gpu-sim) on VM2."""
        dag, targets = self.compile("inventory.example.yml")
        self.assertIn("gpu.json", targets)
        nodes = nodes_by_id(dag)
        self.assertEqual(nodes["gpu-0"]["kind"], "service")
        self.assertEqual([p["id"] for p in nodes["gpu-0"]["depends_on"]], ["workload-vm2"])
        self.assertEqual(nodes["cloud-workload"]["observed_via"], ["vpn-tunnel"])

    def test_l62_example_topology_sees_the_tunnel_and_the_public_path_through_vm1_uplink(self):
        dag, _ = self.compile("inventory.example.yml")
        nodes = nodes_by_id(dag)
        self.assertEqual(nodes["vm1-uplink"]["kind"], "uplink")
        self.assertEqual(nodes["vpn-tunnel"]["observed_via"], ["vm1-uplink"])
        self.assertEqual(nodes["cloud-ingress"]["observed_via"], ["vm1-uplink"])

    def test_exporter_targets_name_a_dag_node(self):
        """L56: ExporterDown on the postgres or gpu job must land on the service, not the host.

        up{job=...} carries only target labels. Without a service label that is a DAG node
        or alias, the Engine falls back to host= and marks all of workload-vm2 unknown.
        """
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            result = self.run_cli(self.example_inventory(directory, "inventory.example.yml"), directory)
            self.assertEqual(result.returncode, 0, result.stderr)
            dag = json.loads((directory / "dag.json").read_text(encoding="utf-8"))
            files = {name: json.loads((directory / "targets" / name).read_text(encoding="utf-8"))
                     for name in ("postgres.json", "gpu.json")}
        names = {}
        for node in dag["nodes"]:
            names[node["id"]] = node["id"]
            for alias in node.get("aliases", []):
                names[alias] = node["id"]
        self.assertEqual(names.get(files["postgres.json"][0]["labels"].get("service")), "workload-db")
        self.assertEqual(names.get(files["gpu.json"][0]["labels"].get("service")), "gpu-0")

    def test_gpu_target_service_label_can_be_overridden(self):
        result = render.build_targets_from_inventory({"hosts": [{
            "host": "workload-vm2", "address": "192.0.2.21", "profiles": ["gpu"],
            "gpu_service": "dcgm-exporter"}]})
        self.assertEqual(result["gpu.json"][0]["labels"]["service"], "dcgm-exporter")

    def test_example_inventory_compiles_the_reference_topology(self):
        dag, targets = self.compile("inventory.example.yml")
        self.assertEqual(targets, ["alloy.json", "cadvisor.json", "expected.rules.yml", "gpu.json", "http.json",
                                   "icmp.json", "node.json", "postgres.json", "vpn-tunnel.json"])
        nodes = nodes_by_id(dag)
        self.assertEqual(set(nodes), {"vm1-uplink", "vpn-tunnel", "cloud-workload", "cloud-ingress", "workload-vm2",
                                      "workload-db", "node-exporter", "cadvisor", "gpu-0"})
        self.assertEqual(nodes["cloud-workload"]["depends_on"], [])
        self.assertEqual(nodes["cloud-workload"]["observed_via"], ["vpn-tunnel"])
        self.assertEqual([p["id"] for p in nodes["cloud-ingress"]["depends_on"]], ["cloud-workload"])
        # On-prem dependencies:
        self.assertEqual([p["id"] for p in nodes["workload-db"]["depends_on"]], ["workload-vm2"])
        self.assertEqual(nodes["workload-db"]["aliases"], ["postgres", "postgres-exporter"])
        for exporter in ("node-exporter", "cadvisor"):
            self.assertEqual([p["id"] for p in nodes[exporter]["depends_on"]], ["workload-vm2"])

    def test_example_inventory_probes_caddy_healthz_as_cloud_ingress(self):
        """L10: Caddy answers /healthz itself; it is the only public probe."""
        with tempfile.TemporaryDirectory() as raw:
            inv = render.read_inventory(self.example_inventory(Path(raw), "inventory.example.yml"))
        targets = render.build_targets_from_inventory(inv)
        dag = render.build_dag_from_inventory(inv)
        public = [t for t in targets["http.json"] if t["labels"].get("path") == "public"]
        self.assertEqual([t["targets"][0] for t in public], ["https://cloud.example.com/healthz"])
        self.assertEqual(public[0]["labels"]["service"], "cloud-ingress")
        self.assertEqual(public[0]["labels"]["module"], "http_ingress")
        self.assertEqual(nodes_by_id(dag)["cloud-ingress"]["aliases"], ["caddy"])

    def test_http_probe_supports_explicit_url_and_path_label_override(self):
        inventory = {
            "hosts": [{
                "host": "cloud-workload",
                "address": "100.64.0.10",
                "path": "tailscale",
                "profiles": ["node", "http"],
                "http_probes": [{
                    "service": "svc-a",
                    "url": "https://cloud.example.com/readyz",
                    "module": "http_ingress",
                    "path_label": "public",
                    "target_id": "http-cloud-public-readyz",
                }],
            }],
        }
        result = render.build_targets_from_inventory(inventory)
        self.assertEqual(result["node.json"][0]["labels"]["path"], "tailscale")
        self.assertEqual(result["http.json"][0]["targets"], ["https://cloud.example.com/readyz"])
        self.assertEqual(result["http.json"][0]["labels"]["path"], "public")

    def test_inventory_without_topology_writes_no_dag(self):
        inventory = {"hosts": [{"host": "workload-vm2", "address": "192.0.2.21"}]}
        self.assertIsNone(render.build_dag_from_inventory(inventory))
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            path = directory / "inventory.json"
            path.write_text(json.dumps(inventory), encoding="utf-8")
            result = self.run_cli(path, directory)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse((directory / "dag.json").exists())

    def test_cyclic_topology_fails_the_render(self):
        inventory = {
            "hosts": [{"host": "workload-vm2", "address": "192.0.2.21"}],
            "topology": {"nodes": [
                {"id": "a", "depends_on": ["b"]},
                {"id": "b", "depends_on": ["a"]},
            ]},
        }
        with self.assertRaisesRegex(ValueError, "cycle"):
            render.build_dag_from_inventory(inventory)
        with tempfile.TemporaryDirectory() as raw:
            directory = Path(raw)
            path = directory / "inventory.json"
            path.write_text(json.dumps(inventory), encoding="utf-8")
            result = self.run_cli(path, directory)
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("cycle", result.stderr)
            self.assertFalse((directory / "dag.json").exists())


if __name__ == "__main__":
    unittest.main()
