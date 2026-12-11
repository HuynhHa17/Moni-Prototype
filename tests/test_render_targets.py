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


PROBE = [{"service": "catalog-api", "port": "8080", "path": "/catalog/readyz"}]


class TargetRenderingTests(unittest.TestCase):
    def test_host_uses_own_address_and_standard_labels(self):
        result = render.build_targets_from_inventory({"hosts": [{
            "host": "alice-workload", "address": "192.0.2.21", "profiles": ["node", "http"],
            "http_probes": [{"service": "catalog-api", "port": "8181", "path": "/catalog/readyz"}],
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
        self.assertEqual(result["http.json"][0]["targets"], ["http://192.0.2.21:8181/catalog/readyz"])
        self.assertEqual(result["http.json"][0]["labels"]["target_id"], "http-alice-workload-catalog-api")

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
      - service: catalog-api
        port: 8080
        path: /catalog/livez
      - service: order-api
        port: 8080
        path: /order/readyz
        module: http_app
"""
        with tempfile.TemporaryDirectory() as directory:
            inv_path = Path(directory) / "inventory.yml"
            inv_path.write_text(yaml_text, encoding="utf-8")
            result = render.build_targets_from_inventory(render.read_inventory(inv_path))
        self.assertEqual(len(result["node.json"]), 1)
        self.assertEqual([item["labels"]["target_id"] for item in result["http.json"]],
                         ["http-workload-vm2-catalog-api", "http-workload-vm2-order-api"])
        self.assertEqual([p["labels"]["module"] for p in result["http.json"]], ["http_workload", "http_app"])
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

    def test_removed_profiles_are_rejected(self):
        for profile in ("items" + "-api", "snmp", "redfish", "node-public"):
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
        self.assertEqual(result["http.json"][0]["targets"], ["http://[2001:db8::21]:8080/catalog/readyz"])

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

    def test_example_inventory_has_no_dc_simulation_and_has_gpu(self):
        """Part B: the UPS/PDU/switch simulation is gone; the DC tier is one GPU (gpu-sim)."""
        dag, targets = self.compile("inventory.example.yml")
        ids = {node["id"] for node in dag["nodes"]}
        self.assertFalse(ids & {"mains", "ups-a", "pdu-a", "dc01-srv01", "sw-01", "rack-01-env"})
        self.assertNotIn("snmp.json", targets)
        self.assertNotIn("redfish.json", targets)
        self.assertIn("gpu.json", targets)
        nodes = nodes_by_id(dag)
        self.assertEqual(nodes["gpu-0"]["kind"], "service")
        self.assertEqual([p["id"] for p in nodes["gpu-0"]["depends_on"]], ["workload-vm2"])
        self.assertEqual(nodes["cloud-workload"]["observed_via"], ["vpn-tunnel"])

    def test_example_inventory_compiles_the_reference_topology(self):
        dag, targets = self.compile("inventory.example.yml")
        self.assertIn("postgres.json", targets)
        self.assertIn("shop-api.json", targets)
        self.assertIn("vpn-tunnel.json", targets)
        self.assertNotIn("ec2-node-" "public.json", targets)
        nodes = nodes_by_id(dag)
        self.assertEqual(nodes["cloud-workload"]["depends_on"], [])
        self.assertEqual(nodes["cloud-workload"]["observed_via"], ["vpn-tunnel"])
        # INF-03 Hybrid Shoe Shop dependencies:
        self.assertEqual([p["id"] for p in nodes["payment-mock"]["depends_on"]], ["cloud-workload"])
        self.assertEqual(nodes["payment-mock"]["observed_via"], ["vpn-tunnel"])
        self.assertEqual(
            [p["id"] for p in nodes["catalog-api"]["depends_on"]],
            ["cloud-workload", "vpn-tunnel", "workload-db"],
        )
        self.assertEqual(
            [p["id"] for p in nodes["order-api"]["depends_on"]],
            ["catalog-api", "cloud-workload", "payment-mock", "vpn-tunnel", "workload-db"],
        )
        # On-Prem Data Tier dependencies:
        self.assertEqual([p["id"] for p in nodes["workload-db"]["depends_on"]], ["workload-vm2"])
        self.assertEqual(nodes["workload-db"]["aliases"], ["postgres", "postgres-exporter"])
        self.assertNotIn("pg-backup", nodes)  # BAK-01: backup removed from VM2
        for exporter in ("node-exporter", "cadvisor"):
            self.assertEqual([p["id"] for p in nodes[exporter]["depends_on"]], ["workload-vm2"])
        self.assertLess(dag["order"].index("workload-db"), dag["order"].index("catalog-api"))
        self.assertLess(dag["order"].index("catalog-api"), dag["order"].index("order-api"))
        self.assertLess(dag["order"].index("payment-mock"), dag["order"].index("order-api"))

    def test_every_cloud_service_node_in_dag_has_public_blackbox_probe(self):
        """INF-03 contract: every cloud role has a /readyz probe over the public path.

        L10: that probe belongs to the endpoint node public-<role> (which depends on the
        role and on cloud-ingress); the role itself is probed over Tailscale."""
        for inv_name in ("inventory.example.yml",):
            with self.subTest(inventory=inv_name), tempfile.TemporaryDirectory() as raw:
                inv_path = self.example_inventory(Path(raw), inv_name)
                inv = render.read_inventory(inv_path)
                targets = render.build_targets_from_inventory(inv)
                dag = render.build_dag_from_inventory(inv)
                nodes = nodes_by_id(dag)
                cloud_services = [
                    nid for nid, node in nodes.items()
                    if node.get("kind") == "service" and nid != "cloud-ingress"
                    and any(dep["id"] == "cloud-workload" for dep in node.get("depends_on", []))
                ]
                self.assertEqual(sorted(cloud_services), ["catalog-api", "order-api", "payment-mock"])
                endpoint_of = {
                    dep["id"]: nid for nid, node in nodes.items() if node.get("kind") == "endpoint"
                    for dep in node.get("depends_on", []) if dep["id"] != "cloud-ingress"
                }
                public_probes_by_svc: dict[str, list[dict]] = {}
                tailscale_svcs = set()
                for probe in targets["http.json"]:
                    labels = probe["labels"]
                    if labels.get("path") == "public":
                        public_probes_by_svc.setdefault(labels["service"], []).append(probe)
                    elif labels.get("path") == "tailscale":
                        tailscale_svcs.add(labels["service"])
                self.assertEqual(tailscale_svcs, set(cloud_services))
                public_probes_by_svc = {svc: public_probes_by_svc.get(endpoint_of.get(svc), [])
                                        for svc in cloud_services}
                for svc in cloud_services:
                    self.assertGreaterEqual(
                        len(public_probes_by_svc.get(svc, [])),
                        1,
                        f"{inv_name}: cloud service {svc!r} lacks a path=public Blackbox probe",
                    )
                    self.assertTrue(
                        any(p["targets"][0].endswith("/readyz") for p in public_probes_by_svc[svc]),
                        f"{inv_name}: cloud service {svc!r} lacks a /readyz public probe",
                    )

    def test_example_inventory_probes_caddy_healthz_as_cloud_ingress(self):
        """L10: Caddy answers /healthz itself; public role probes belong to public-<role>."""
        with tempfile.TemporaryDirectory() as raw:
            inv = render.read_inventory(self.example_inventory(Path(raw), "inventory.example.yml"))
        targets = render.build_targets_from_inventory(inv)
        dag = render.build_dag_from_inventory(inv)
        public = [t for t in targets["http.json"] if t["labels"].get("path") == "public"]
        healthz = [t for t in public if t["targets"][0].endswith("/healthz")]
        self.assertEqual(len(healthz), 1)
        self.assertEqual(healthz[0]["labels"]["service"], "cloud-ingress")
        nodes = nodes_by_id(dag)
        self.assertEqual(nodes["cloud-ingress"]["aliases"], ["caddy"])
        for role, svc in (("catalog", "catalog-api"), ("order", "order-api"), ("payment", "payment-mock")):
            probes = [t for t in public if f"/{role}/" in t["targets"][0]]
            self.assertTrue(probes)
            self.assertEqual({t["labels"]["service"] for t in probes}, {f"public-{role}"})
            self.assertEqual(sorted(p["id"] for p in nodes[f"public-{role}"]["depends_on"]),
                             sorted(["cloud-ingress", svc]))

    def test_http_probe_supports_explicit_url_and_path_label_override(self):
        inventory = {
            "hosts": [{
                "host": "cloud-workload",
                "address": "100.64.0.10",
                "path": "tailscale",
                "profiles": ["node", "http"],
                "http_probes": [{
                    "service": "catalog-api",
                    "url": "https://cloud.example.com/readyz",
                    "module": "http_app",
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
