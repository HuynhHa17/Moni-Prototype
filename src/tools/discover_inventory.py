"""Dynamic Topology & Inventory Discovery Compiler (SCALE-01: 500+ Hosts Zero-Restart).

Bridges enterprise CMDB/NetBox JSON exports and live Docker Engine / Compose container
metadata into Moni's validated ``inventory`` schema, then compiles atomic Prometheus
``file_sd`` targets (``*.json`` + ``expected.rules.yml``) and Correlation Engine
``.runtime/dag.json`` — picked up live by Prometheus (15s ``file_sd``) and ``Engine``
(``reload_dag_if_changed``) with **zero container restarts**.

Uses only Python's standard library.

Supported discovery & verification modes:
1. ``--cmdb-json <path_or_url>``: imports NetBox / CMDB device + service JSON records
   (accepts either NetBox ``{"results": [...]}`` or Moni ``{"hosts": [...], "services": [...]}``).
2. ``--docker-inspect-json <path>`` / ``--docker-sock <unix_socket>``: discovers running
   Compose containers on ``--docker-host <host_id>``, populates ``expected_containers``,
   and synthesizes DAG service nodes honoring ``moni.depends_on`` / ``moni.node_id`` labels.
3. ``--merge-base <inventory.yml>``: overlays discovered hosts, containers, and DAG edges
   onto a base hybrid inventory without clobbering manual uplink / VPN tunnel definitions.
4. ``--benchmark-scale <N>`` (e.g. ``500``): generates a realistic ``N``-host multi-site /
   multi-rack / hybrid-cloud topology (~``3 * N`` DAG nodes), compiles all ``file_sd`` +
   ``dag.json`` artifacts, and benchmarks ``correlator.attribute`` blast-radius latency.
"""

from __future__ import annotations

import argparse
import copy
import http.client
import importlib.util
import json
from pathlib import Path
import socket
import sys
import time
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
ENGINE_DIR = ROOT / "src/engine"
RENDER_MODULE_PATH = Path(__file__).resolve().parent / "render_targets.py"


def _load_render_targets():
    spec = importlib.util.spec_from_file_location("moni_render_targets", RENDER_MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class _UnixSocketHTTPConnection(http.client.HTTPConnection):
    def __init__(self, sock_path: str, timeout: float = 5.0):
        super().__init__("localhost", timeout=timeout)
        self._sock_path = sock_path

    def connect(self) -> None:
        s = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        s.settimeout(self.timeout)
        s.connect(self._sock_path)
        self.sock = s


def fetch_docker_containers_from_socket(sock_path: str = "/var/run/docker.sock") -> list[dict]:
    """Query local Docker Engine ``GET /containers/json`` over a Unix domain socket."""
    conn = _UnixSocketHTTPConnection(sock_path, timeout=5.0)
    try:
        conn.request("GET", "/containers/json")
        resp = conn.getresponse()
        body = resp.read().decode("utf-8")
        if resp.status != 200:
            raise ValueError(f"Docker socket HTTP {resp.status}: {body[:160]}")
        data = json.loads(body)
        return list(data) if isinstance(data, list) else []
    finally:
        conn.close()


def _empty_inventory(environment: str = "production") -> dict:
    return {
        "environment": environment,
        "defaults": {"site": "dc-01", "rack": "rack-01", "team": "infra"},
        "hosts": [],
        "topology": {"nodes": []},
    }


def _index_hosts(inv: dict) -> dict[str, dict]:
    return {str(h["host"]): h for h in inv.get("hosts", []) if isinstance(h, dict) and h.get("host")}


def _index_nodes(inv: dict) -> dict[str, dict]:
    topo = inv.setdefault("topology", {})
    nodes = topo.setdefault("nodes", [])
    return {str(n["id"]): n for n in nodes if isinstance(n, dict) and n.get("id")}


def merge_cmdb_records(base_inv: dict, payload: dict) -> dict:
    """Merge NetBox (``results``) or CMDB (``hosts`` + ``services``) JSON into ``base_inv``."""
    inv = copy.deepcopy(base_inv)
    hosts_by_id = _index_hosts(inv)
    nodes_by_id = _index_nodes(inv)

    raw_devices = payload.get("hosts")
    if raw_devices is None and isinstance(payload.get("results"), list):
        raw_devices = payload["results"]
    for dev in raw_devices or []:
        if not isinstance(dev, dict):
            continue
        host_id = str(dev.get("host") or dev.get("name") or "").strip()
        if not host_id:
            continue
        addr = dev.get("address")
        if not addr and isinstance(dev.get("primary_ip4"), dict):
            addr = str(dev["primary_ip4"].get("address", "")).split("/", 1)[0]
        if not addr:
            continue

        custom = dev.get("custom_fields") if isinstance(dev.get("custom_fields"), dict) else {}
        site = (
            dev["site"].get("slug") if isinstance(dev.get("site"), dict)
            else dev.get("site") or custom.get("site") or inv.get("defaults", {}).get("site", "dc-01")
        )
        rack = (
            dev["rack"].get("name") if isinstance(dev.get("rack"), dict)
            else dev.get("rack") or custom.get("rack") or inv.get("defaults", {}).get("rack", "rack-01")
        )
        team = str(dev.get("team") or custom.get("team") or inv.get("defaults", {}).get("team", "infra"))
        profiles = list(dev.get("profiles") or custom.get("profiles") or ["node", "icmp", "alloy"])
        observed_via = list(dev.get("observed_via") or custom.get("observed_via") or [])
        depends_on = list(dev.get("depends_on") or custom.get("depends_on") or [])

        entry = hosts_by_id.get(host_id)
        if entry is None:
            entry = {"host": host_id}
            inv.setdefault("hosts", []).append(entry)
            hosts_by_id[host_id] = entry
        entry.update({
            "address": str(addr).split("/", 1)[0],
            "site": str(site),
            "rack": str(rack),
            "team": team,
            "profiles": profiles,
        })
        for opt_key in ("path", "vpn_node", "node_port", "cadvisor_port", "postgres_exporter_port", "alloy_port", "http_probes"):
            if opt_key in dev:
                entry[opt_key] = dev[opt_key]

        node = nodes_by_id.get(host_id)
        if node is None:
            node = {"id": host_id, "kind": str(dev.get("kind") or ("cloud-vm" if "cloud" in str(site) else "vm"))}
            inv["topology"]["nodes"].append(node)
            nodes_by_id[host_id] = node
        if depends_on:
            node["depends_on"] = sorted(set(node.get("depends_on") or []) | {str(x) for x in depends_on})
        if observed_via:
            node["observed_via"] = sorted(set(node.get("observed_via") or []) | {str(x) for x in observed_via})

    for svc in payload.get("services") or []:
        if not isinstance(svc, dict) or not svc.get("id"):
            continue
        sid = str(svc["id"]).strip()
        node = nodes_by_id.get(sid)
        if node is None:
            node = {"id": sid, "kind": str(svc.get("kind") or "service")}
            inv["topology"]["nodes"].append(node)
            nodes_by_id[sid] = node
        deps = [str(x) for x in (svc.get("depends_on") or [])]
        if svc.get("host"):
            deps.append(str(svc["host"]))
        if deps:
            node["depends_on"] = sorted(set(node.get("depends_on") or []) | set(deps))
        if svc.get("observed_via"):
            node["observed_via"] = sorted(set(node.get("observed_via") or []) | {str(x) for x in svc["observed_via"]})
        if svc.get("aliases"):
            node["aliases"] = sorted(set(node.get("aliases") or []) | {str(x) for x in svc["aliases"]})
        if svc.get("gate"):
            node["gate"] = str(svc["gate"])
        if svc.get("k") is not None:
            node["k"] = int(svc["k"])

    return inv


def merge_docker_containers(base_inv: dict, containers: list[dict], host_id: str) -> dict:
    """Attach live Docker/Compose containers & ``moni.*`` DAG labels onto ``host_id``."""
    inv = copy.deepcopy(base_inv)
    hosts_by_id = _index_hosts(inv)
    nodes_by_id = _index_nodes(inv)

    if host_id not in hosts_by_id:
        raise ValueError(f"docker-host {host_id!r} does not exist in inventory hosts")
    host_entry = hosts_by_id[host_id]
    if host_id not in nodes_by_id:
        node = {"id": host_id, "kind": "vm"}
        inv["topology"]["nodes"].append(node)
        nodes_by_id[host_id] = node

    existing_ctns = {
        (str(c.get("project", "")), str(c.get("service", "")))
        for c in (host_entry.get("expected_containers") or [])
        if isinstance(c, dict)
    }
    ctn_list = list(host_entry.get("expected_containers") or [])

    for raw in containers:
        if not isinstance(raw, dict):
            continue
        # Support both `docker inspect` (Config.Labels) and `/containers/json` (Labels)
        labels = raw.get("Labels")
        if not isinstance(labels, dict):
            cfg = raw.get("Config")
            labels = cfg.get("Labels") if isinstance(cfg, dict) else {}
        if not isinstance(labels, dict):
            continue
        if str(labels.get("moni.ignore", "")).lower() in ("1", "true", "yes"):
            continue

        project = str(labels.get("com.docker.compose.project") or "").strip()
        service = str(labels.get("com.docker.compose.service") or "").strip()
        if project and service and (project, service) not in existing_ctns:
            ctn_list.append({"project": project, "service": service})
            existing_ctns.add((project, service))

        # Build or enrich DAG node when container declares moni.node_id / moni.depends_on / moni.track=true
        explicit_node = str(labels.get("moni.node_id") or "").strip()
        raw_deps = str(labels.get("moni.depends_on") or "").strip()
        track = str(labels.get("moni.track", "")).lower() in ("1", "true", "yes")
        if explicit_node or raw_deps or track:
            nid = explicit_node or (f"{host_id}-{service}" if service else "")
            if not nid:
                continue
            extra_deps = [d.strip() for d in raw_deps.split(",") if d.strip()]
            deps = sorted({host_id, *extra_deps} - {nid})
            node = nodes_by_id.get(nid)
            if node is None:
                kind = str(labels.get("moni.kind") or ("exporter" if "exporter" in nid else "service"))
                node = {"id": nid, "kind": kind, "depends_on": deps}
                inv["topology"]["nodes"].append(node)
                nodes_by_id[nid] = node
            else:
                node["depends_on"] = sorted(set(node.get("depends_on") or []) | set(deps))
            raw_aliases = [a.strip() for a in str(labels.get("moni.aliases") or "").split(",") if a.strip()]
            if raw_aliases:
                node["aliases"] = sorted(set(node.get("aliases") or []) | set(raw_aliases))

    if ctn_list:
        host_entry["expected_containers"] = sorted(ctn_list, key=lambda c: (c["project"], c["service"]))
        profs = list(host_entry.get("profiles") or ["node", "icmp"])
        if "cadvisor" not in profs:
            profs.append("cadvisor")
        host_entry["profiles"] = profs
    return inv


def generate_synthetic_enterprise_inventory(host_count: int = 500) -> dict:
    """Generate a realistic ``host_count``-server multi-rack/multi-site/cloud hybrid inventory.

    Uses RFC 5737 documentation/CGNAT test blocks (``198.51.100.x``, ``203.0.113.x``, ``100.64.x.y``)
    so no private LAN IPs ever appear. Builds:
      - ``vm1-uplink`` -> ``vpn-cloud-ap`` + ``dc-core-sw`` -> ``rack-tor-01..K``
      - ``host_count`` hosts (~80% on-prem across racks of 25 servers, ~20% cloud behind VPN)
      - 2 dependent service/database/app nodes per host (~``3 * host_count`` DAG nodes total).
    """
    if host_count < 3:
        raise ValueError("host_count must be >= 3")

    rack_count = max(1, (host_count + 24) // 25)
    nodes: list[dict] = [
        {"id": "vm1-uplink", "kind": "uplink"},
        {"id": "vpn-cloud-ap", "kind": "tunnel", "observed_via": ["vm1-uplink"]},
        {"id": "dc-core-sw", "kind": "switch"},
    ]
    for r in range(1, rack_count + 1):
        nodes.append({
            "id": f"rack-tor-{r:02d}",
            "kind": "switch",
            "depends_on": ["dc-core-sw"],
        })

    hosts: list[dict] = []
    for idx in range(1, host_count + 1):
        b2 = (idx // 250) % 64
        b3 = (idx % 250) + 1
        addr = f"100.64.{b2}.{b3}"
        is_cloud = (idx % 5 == 0)
        rack_idx = ((idx - 1) // 25) + 1
        rack_name = "cloud" if is_cloud else f"rack-{rack_idx:02d}"
        site = "cloud-ap" if is_cloud else "onprem-dc1"
        host_id = f"cloud-app-{idx:04d}" if is_cloud else f"srv-{idx:04d}"

        profiles = ["node", "icmp", "alloy"]
        host_rec: dict = {
            "host": host_id,
            "address": addr,
            "site": site,
            "rack": rack_name,
            "team": "cloud" if is_cloud else ("data" if idx % 3 == 0 else "platform"),
            "profiles": profiles,
        }
        if is_cloud:
            host_rec["path"] = "tailscale"
            nodes.append({
                "id": host_id,
                "kind": "cloud-vm",
                "observed_via": ["vpn-cloud-ap"],
            })
        else:
            tor_id = f"rack-tor-{rack_idx:02d}"
            nodes.append({
                "id": host_id,
                "kind": "vm",
                "depends_on": [tor_id],
            })
        hosts.append(host_rec)

        db_id = f"db-{idx:04d}"
        app_id = f"svc-{idx:04d}"
        nodes.append({"id": db_id, "kind": "service", "depends_on": [host_id]})
        nodes.append({"id": app_id, "kind": "service", "depends_on": [host_id, db_id]})

    return {
        "environment": "scale-benchmark",
        "defaults": {"site": "onprem-dc1", "rack": "rack-01", "team": "platform"},
        "hosts": hosts,
        "topology": {"nodes": nodes},
    }


def benchmark_scale(host_count: int = 500) -> dict:
    """Compile a ``host_count``-host inventory and measure render + DAG correlation latency."""
    rt = _load_render_targets()
    if str(ENGINE_DIR) not in sys.path:
        sys.path.insert(0, str(ENGINE_DIR))
    from core.correlator import DOWN, UNKNOWN, UP, attribute
    from core.dag import load_json as load_dag_json

    t0 = time.perf_counter()
    inv = generate_synthetic_enterprise_inventory(host_count)
    t_gen_ms = (time.perf_counter() - t0) * 1000.0

    t1 = time.perf_counter()
    targets = rt.build_targets_from_inventory(inv)
    dag_json = rt.build_dag_from_inventory(inv)
    t_compile_ms = (time.perf_counter() - t1) * 1000.0

    dag = load_dag_json(dag_json)
    # Simulate simultaneous Rack-01 ToR switch outage (75 cascading alerts) + Cloud VPN cut (blinded cloud VMs)
    from core.watermark import descendants
    obs: dict[str, str] = {nid: UP for nid in dag.nodes}
    obs["rack-tor-01"] = DOWN
    for nid in descendants(dag, "rack-tor-01"):
        obs[nid] = DOWN
    obs["vpn-cloud-ap"] = DOWN
    for nid in dag.nodes:
        if "vpn-cloud-ap" in dag.observed_via(nid):
            obs[nid] = UNKNOWN

    t2 = time.perf_counter()
    res = attribute(dag, obs)
    raw_root_set = set(res.roots)
    blinded_into = {
        child: src
        for src, child in dag.observations
        if src in raw_root_set and obs.get(src) == DOWN and child in raw_root_set and obs.get(child) == UNKNOWN
    }
    final_roots = sorted(r for r in res.roots if r not in blinded_into)
    t_corr_ms = (time.perf_counter() - t2) * 1000.0

    expected_rules_cnt = len(targets["expected.rules.yml"]["groups"][0]["rules"])
    return {
        "hosts": host_count,
        "dag_nodes": len(dag.nodes),
        "dag_edges": len(dag.edges),
        "dag_version": dag.version,
        "prometheus_node_targets": len(targets["node.json"]),
        "expected_recording_rules": expected_rules_cnt,
        "generate_ms": round(t_gen_ms, 2),
        "compile_targets_and_dag_ms": round(t_compile_ms, 2),
        "correlate_blast_radius_ms": round(t_corr_ms, 2),
        "roots_identified": final_roots,
        "raw_abnormal_nodes_collapsed": sum(1 for v in obs.values() if v != UP),
        "cards_emitted": len(final_roots),
    }


def _read_json_source(src: str) -> dict | list:
    if src.startswith(("http://", "https://")):
        with urllib.request.urlopen(src, timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))
    return json.loads(Path(src).read_text(encoding="utf-8"))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--merge-base", type=Path, help="Base inventory.yml / JSON to overlay discovered assets onto")
    parser.add_argument("--cmdb-json", help="Path or HTTP(S) URL to NetBox / CMDB JSON export")
    parser.add_argument("--docker-inspect-json", type=Path, help="Path to `docker inspect` or `/containers/json` file")
    parser.add_argument("--docker-sock", help="Path to local Unix Docker socket (e.g. /var/run/docker.sock)")
    parser.add_argument("--docker-host", default="monitoring-vm1", help="Inventory host ID owning the discovered containers")
    parser.add_argument("--inventory-out", type=Path, help="Write merged inventory JSON to this path")
    parser.add_argument("--output-dir", type=Path, help="Compile Prometheus file_sd targets atomically to this directory")
    parser.add_argument("--dag-output", type=Path, help="Compile Engine .runtime/dag.json atomically to this path")
    parser.add_argument("--benchmark-scale", type=int, metavar="N", help="Benchmark N-host (e.g. 500) compile & DAG attribution")
    args = parser.parse_args(argv)

    if args.benchmark_scale is not None:
        report = benchmark_scale(args.benchmark_scale)
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 0

    rt = _load_render_targets()
    inv = rt.read_inventory(args.merge_base) if args.merge_base else _empty_inventory()

    if args.cmdb_json:
        payload = _read_json_source(args.cmdb_json)
        if not isinstance(payload, dict):
            raise SystemExit("--cmdb-json root must be a JSON object")
        inv = merge_cmdb_records(inv, payload)

    if args.docker_inspect_json:
        ctns = json.loads(args.docker_inspect_json.read_text(encoding="utf-8"))
        if not isinstance(ctns, list):
            raise SystemExit("--docker-inspect-json must contain a JSON array of containers")
        inv = merge_docker_containers(inv, ctns, host_id=args.docker_host)

    if args.docker_sock:
        ctns = fetch_docker_containers_from_socket(args.docker_sock)
        inv = merge_docker_containers(inv, ctns, host_id=args.docker_host)

    targets = rt.build_targets_from_inventory(inv)
    dag = rt.build_dag_from_inventory(inv)

    if args.inventory_out:
        args.inventory_out.parent.mkdir(parents=True, exist_ok=True)
        rt.write_atomic(args.inventory_out, json.dumps(inv, ensure_ascii=False, indent=2) + "\n")
    if args.output_dir:
        args.output_dir.mkdir(parents=True, exist_ok=True)
        for name, entries in targets.items():
            rt.write_atomic(args.output_dir / name, json.dumps(entries, ensure_ascii=False, indent=2) + "\n")
    if args.dag_output and dag is not None:
        args.dag_output.parent.mkdir(parents=True, exist_ok=True)
        rt.write_atomic(args.dag_output, json.dumps(dag, ensure_ascii=False, indent=2) + "\n")

    summary = {
        "hosts": len(inv.get("hosts", [])),
        "node_targets": len(targets["node.json"]),
        "dag_version": dag["dag_version"] if dag else None,
        "dag_nodes": len(dag["nodes"]) if dag else 0,
    }
    print(json.dumps(summary, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
