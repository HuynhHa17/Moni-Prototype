"""Build Prometheus file_sd target files from inventory.yml or a lab's private .env.

No network access or deployment is performed. Uses only Python's standard library.
"""

from __future__ import annotations

import argparse
import importlib.util
import ipaddress
import json
import os
from pathlib import Path
import re
import sys
import tempfile
import urllib.parse

ROOT = Path(__file__).resolve().parents[2]
INVENTORY_KEYS = {
    "WORKLOAD_IP", "WORKLOAD_HOST", "WORKLOAD_HTTP_PORT", "ENVIRONMENT",
    "WORKLOAD_CADVISOR_PORT", "DEFAULT_SITE", "DEFAULT_RACK", "DEFAULT_TEAM",
}
VALID_PROFILES = {
    "node", "http", "cadvisor", "items-api", "shop-api",
    "postgres", "icmp", "snmp", "redfish", "vpn-tcp", "node-public",
}
DAG_MODULE = ROOT / "src/engine/core/dag.py"


def _load_dag_module():
    spec = importlib.util.spec_from_file_location("moni_dag", DAG_MODULE)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module  # dataclasses resolve annotations via sys.modules
    spec.loader.exec_module(module)
    return module


def build_dag_from_inventory(inventory: dict) -> dict | None:
    """Compile the optional ``topology:`` block into the DAG JSON (spec v12, 5.1).

    Returns None when the inventory declares no topology, so older
    inventories keep rendering exactly as before. Raises ValueError on a
    malformed topology or a cycle.
    """
    topology = inventory.get("topology")
    if topology in (None, {}, ""):
        return None
    dag = _load_dag_module().load_topology(topology)
    return dag.to_json()


def read_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line_number, line in enumerate(path.read_text(encoding="utf-8-sig").splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        key, separator, value = line.partition("=")
        if not separator or not re.fullmatch(r"[A-Z][A-Z0-9_]*", key.strip()):
            raise ValueError(f"{path.name}:{line_number}: expected KEY=value")
        key, value = key.strip(), value.strip()
        if key in values:
            raise ValueError(f"{path.name}:{line_number}: duplicate key {key}")
        if value.startswith(("'", '"')):
            if len(value) < 2 or value[-1] != value[0]:
                raise ValueError(f"{path.name}:{line_number}: unmatched quote")
            value = value[1:-1]
        if key in INVENTORY_KEYS and ("$" in value or "`" in value):
            raise ValueError(f"{key}: use a literal value, without shell expansion")
        values[key] = value
    return values


def _parse_scalar(raw: str, where: str):
    raw = raw.strip()
    if raw == "":
        return ""
    if raw.startswith("[") and raw.endswith("]"):
        inner = raw[1:-1].strip()
        if not inner:
            return []
        return [_parse_scalar(part, where) for part in inner.split(",")]
    if raw.startswith(("'", '"')):
        if len(raw) < 2 or raw[-1] != raw[0]:
            raise ValueError(f"{where}: unmatched quote")
        value = raw[1:-1]
    else:
        value = raw
    if "$" in value or "`" in value:
        raise ValueError(f"{where}: use a literal value, without shell expansion")
    return value


def _strip_comment(line: str) -> str:
    in_quote: str | None = None
    for idx, ch in enumerate(line):
        if ch in ("'", '"'):
            if in_quote is None:
                in_quote = ch
            elif in_quote == ch:
                in_quote = None
        elif ch == "#" and in_quote is None:
            return line[:idx]
    return line


def read_inventory(path: Path) -> dict:
    """Parse inventory.yml (JSON or structured YAML subset) using stdlib only."""
    text = path.read_text(encoding="utf-8-sig")
    stripped = text.strip()
    if stripped.startswith("{"):
        data = json.loads(stripped)
        if not isinstance(data, dict):
            raise ValueError(f"{path.name}: root must be a mapping")
        return data

    lines: list[tuple[int, int, str]] = []
    for line_no, raw_line in enumerate(text.splitlines(), 1):
        cleaned = _strip_comment(raw_line).rstrip()
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(" "))
        if "\t" in cleaned[:indent]:
            raise ValueError(f"{path.name}:{line_no}: tabs are not allowed for indentation")
        lines.append((line_no, indent, cleaned.strip()))

    def parse_block(index: int, min_indent: int):
        if index >= len(lines):
            return {}, index
        is_list = lines[index][2].startswith("- ") or lines[index][2] == "-"
        if is_list:
            items = []
            list_indent = lines[index][1]
            while index < len(lines) and lines[index][1] == list_indent:
                line_no, indent, content = lines[index]
                if not (content.startswith("- ") or content == "-"):
                    break
                rest = content[2:].strip() if content.startswith("- ") else ""
                index += 1
                if not rest:
                    val, index = parse_block(index, indent + 1)
                    items.append(val)
                elif ":" in rest and not rest.startswith(("'", '"', "[")):
                    key, _, raw_val = rest.partition(":")
                    key = key.strip()
                    item: dict = {}
                    raw_val = raw_val.strip()
                    if raw_val:
                        item[key] = _parse_scalar(raw_val, f"{path.name}:{line_no}")
                    else:
                        item[key], index = parse_block(index, indent + 2)
                    while index < len(lines) and lines[index][1] > indent:
                        sub_line_no, sub_indent, sub_content = lines[index]
                        if ":" not in sub_content:
                            raise ValueError(f"{path.name}:{sub_line_no}: expected key: value")
                        sk, _, sv = sub_content.partition(":")
                        sk, sv = sk.strip(), sv.strip()
                        index += 1
                        if sv:
                            item[sk] = _parse_scalar(sv, f"{path.name}:{sub_line_no}")
                        else:
                            item[sk], index = parse_block(index, sub_indent + 1)
                    items.append(item)
                else:
                    items.append(_parse_scalar(rest, f"{path.name}:{line_no}"))
            return items, index

        mapping: dict = {}
        map_indent = lines[index][1]
        while index < len(lines) and lines[index][1] == map_indent:
            line_no, indent, content = lines[index]
            if content.startswith("- "):
                break
            if ":" not in content:
                raise ValueError(f"{path.name}:{line_no}: expected key: value")
            key, _, raw_val = content.partition(":")
            key, raw_val = key.strip(), raw_val.strip()
            if key in mapping:
                raise ValueError(f"{path.name}:{line_no}: duplicate key {key}")
            index += 1
            if raw_val:
                mapping[key] = _parse_scalar(raw_val, f"{path.name}:{line_no}")
            else:
                if index < len(lines) and lines[index][1] > indent:
                    mapping[key], index = parse_block(index, indent + 1)
                else:
                    mapping[key] = {}
        return mapping, index

    parsed, _ = parse_block(0, 0)
    if not isinstance(parsed, dict):
        raise ValueError(f"{path.name}: root must be a mapping")
    return parsed


def label(value: str, key: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}", value):
        raise ValueError(f"{key}: expected a non-empty label (letters, numbers, _, ., -)")
    return value


def validate_ip(raw_address: str, key: str) -> str:
    try:
        address = ipaddress.ip_address(str(raw_address))
    except ValueError as exc:
        raise ValueError(f"{key}: set the actual IPv4 or IPv6 lab address") from exc
    if address.is_unspecified or address.is_multicast or address.is_loopback:
        raise ValueError(f"{key}: must identify a reachable workload VM")
    return f"[{address}]" if address.version == 6 else str(address)


def port_value(values: dict[str, str], key: str, default: str) -> str:
    return validate_port(values.get(key, default), key)


def validate_port(raw_port, key: str) -> str:
    port = str(raw_port)
    if not port.isascii() or not port.isdigit() or not 1 <= int(port) <= 65535:
        raise ValueError(f"{key}: expected a port from 1 to 65535")
    return port


def env_to_inventory(values: dict[str, str]) -> dict:
    """Convert legacy .env key-value pairs into the structured inventory format."""
    environment = values.get("ENVIRONMENT", "lab")
    defaults = {
        "site": values.get("DEFAULT_SITE", "onprem-lab"),
        "rack": values.get("DEFAULT_RACK", "rack-01"),
        "team": values.get("DEFAULT_TEAM", "infra"),
    }
    http_port = port_value(values, "WORKLOAD_HTTP_PORT", "8080")
    cadvisor_port = port_value(values, "WORKLOAD_CADVISOR_PORT", "8081")
    if cadvisor_port == http_port:
        raise ValueError("WORKLOAD_CADVISOR_PORT: must differ from WORKLOAD_HTTP_PORT")
    hosts = [{
        "host": values.get("WORKLOAD_HOST", "workload-vm2"),
        "address": values.get("WORKLOAD_IP", ""),
        "site": defaults["site"],
        "rack": defaults["rack"],
        "team": defaults["team"],
        "profiles": ["node", "http", "cadvisor"],
        "node_port": "9100",
        "cadvisor_port": cadvisor_port,
        "http_probes": [{"service": "moni-nginx", "port": http_port, "path": "/health"}],
        "_ip_key": "WORKLOAD_IP",
        "_host_key": "WORKLOAD_HOST",
    }]
    return {"environment": environment, "defaults": defaults, "hosts": hosts}


def build_targets_from_inventory(inventory: dict) -> dict[str, list[dict] | dict]:
    environment = label(str(inventory.get("environment", "lab")), "environment")
    defaults = inventory.get("defaults") or {}
    default_site = label(str(defaults.get("site", "onprem-lab")), "defaults.site")
    default_rack = label(str(defaults.get("rack", "rack-01")), "defaults.rack")
    default_team = label(str(defaults.get("team", "infra")), "defaults.team")

    raw_hosts = inventory.get("hosts")
    if not isinstance(raw_hosts, list) or not raw_hosts:
        raise ValueError("inventory.hosts must be a non-empty list")

    nodes, probes, containers, apps, pgs, icmps, snmps, redfishes = [], [], [], [], [], [], [], []
    shop_apps, vpn_tunnels, public_nodes = [], [], []
    expected_containers = []
    seen_hosts: set[str] = set()
    seen_node_addrs: set[str] = set()
    seen_target_ids: set[tuple[str, str, str]] = set()
    seen_expected_containers: set[tuple[str, str, str]] = set()

    for idx, entry in enumerate(raw_hosts):
        if not isinstance(entry, dict):
            raise ValueError(f"hosts[{idx}] must be a mapping")
        host_key = entry.get("_host_key", f"hosts[{idx}].host")
        ip_key = entry.get("_ip_key", f"hosts[{idx}].address")
        host = label(str(entry.get("host", "")), host_key)
        authority = validate_ip(entry.get("address", ""), ip_key)
        site = label(str(entry.get("site", default_site)), f"hosts[{idx}].site")
        rack = label(str(entry.get("rack", default_rack)), f"hosts[{idx}].rack")
        team = label(str(entry.get("team", default_team)), f"hosts[{idx}].team")

        if host in seen_hosts:
            raise ValueError("Each workload must have a distinct host label and IP address")
        seen_hosts.add(host)

        profiles = entry.get("profiles") or ["node"]
        if not isinstance(profiles, list) or not profiles:
            raise ValueError(f"hosts[{idx}].profiles must be a non-empty list")
        unknown = [p for p in profiles if p not in VALID_PROFILES]
        if unknown:
            raise ValueError(f"hosts[{idx}].profiles has unsupported profile(s): {unknown}")

        if "node" in profiles:
            if authority in seen_node_addrs:
                raise ValueError("Each workload must have a distinct host label and IP address")
            seen_node_addrs.add(authority)

        base_labels = {
            "host": host,
            "environment": environment,
            "site": site,
            "rack": rack,
            "team": team,
        }
        raw_path = entry.get("path", "")
        if raw_path != "":
            base_labels["path"] = label(str(raw_path), f"hosts[{idx}].path")

        raw_expected_containers = entry.get("expected_containers", [])
        if not isinstance(raw_expected_containers, list):
            raise ValueError(f"hosts[{idx}].expected_containers must be a list")
        if raw_expected_containers and "cadvisor" not in profiles:
            raise ValueError(f"hosts[{idx}].expected_containers requires the cadvisor profile")
        for container_idx, expected in enumerate(raw_expected_containers):
            where = f"hosts[{idx}].expected_containers[{container_idx}]"
            if not isinstance(expected, dict):
                raise ValueError(f"{where} must be a mapping")
            project = label(str(expected.get("project", "")), f"{where}.project")
            service = label(str(expected.get("service", "")), f"{where}.service")
            key = (host, project, service)
            if key in seen_expected_containers:
                raise ValueError(
                    f"Duplicate expected container service {service} for project {project} on {host}"
                )
            seen_expected_containers.add(key)
            expected_containers.append({
                "labels": {
                    **base_labels,
                    "container_label_com_docker_compose_project": project,
                    "container_label_com_docker_compose_service": service,
                },
            })

        def register(job: str, target_id: str, extra: dict | None = None) -> dict:
            tid = label(target_id, f"hosts[{idx}].target_id")
            key = (job, host, tid)
            if key in seen_target_ids:
                raise ValueError(f"Duplicate target_id {tid} for ({job}, {host})")
            seen_target_ids.add(key)
            return {**base_labels, **(extra or {}), "target_id": tid}

        if "node" in profiles:
            node_port = validate_port(entry.get("node_port", "9100"), f"hosts[{idx}].node_port")
            nodes.append({
                "targets": [f"{authority}:{node_port}"],
                "labels": register("node", f"node-{host}"),
            })

        if "http" in profiles:
            http_probes = entry.get("http_probes") or [
                {"service": "moni-nginx", "port": entry.get("http_port", "8080"), "path": "/health"}
            ]
            if not isinstance(http_probes, list) or not http_probes:
                raise ValueError(f"hosts[{idx}].http_probes must be a non-empty list")
            used_http_ports: set[str] = set()
            for p_idx, probe in enumerate(http_probes):
                where = f"hosts[{idx}].http_probes[{p_idx}]"
                svc = label(str(probe.get("service", f"svc-{p_idx}")), f"{where}.service")
                module = label(str(probe.get("module", "http_workload")), f"{where}.module")
                tid = str(probe.get("target_id", f"http-{host}-{svc}"))
                raw_url = str(probe.get("url", "")).strip()
                if raw_url:
                    if not raw_url.startswith(("http://", "https://")) or any(ch.isspace() for ch in raw_url):
                        raise ValueError(f"{where}.url must be a valid http:// or https:// URL")
                    target_url = raw_url
                else:
                    p_port = validate_port(probe.get("port", "8080"), f"{where}.port")
                    used_http_ports.add(p_port)
                    path = str(probe.get("path", "/health"))
                    if not path.startswith("/"):
                        raise ValueError(f"{where}.path must start with /")
                    scheme = str(probe.get("scheme", "http"))
                    if scheme not in ("http", "https"):
                        raise ValueError(f"{where}.scheme must be http or https")
                    target_url = f"{scheme}://{authority}:{p_port}{path}"
                extra_labels = {"service": svc, "module": module}
                if probe.get("path_label", "") != "":
                    extra_labels["path"] = label(str(probe["path_label"]), f"{where}.path_label")
                probes.append({
                    "targets": [target_url],
                    "labels": register("http", tid, extra_labels),
                })
        else:
            used_http_ports = set()

        if "cadvisor" in profiles:
            cadvisor_port = validate_port(entry.get("cadvisor_port", "8081"), f"hosts[{idx}].cadvisor_port")
            if cadvisor_port in used_http_ports:
                raise ValueError(f"hosts[{idx}].cadvisor_port must differ from http port")
            containers.append({
                "targets": [f"{authority}:{cadvisor_port}"],
                "labels": register("cadvisor", f"cadvisor-{host}"),
            })
        else:
            cadvisor_port = None

        if "items-api" in profiles:
            metrics_port = validate_port(entry.get("items_api_metrics_port", "9797"), f"hosts[{idx}].items_api_metrics_port")
            if metrics_port in used_http_ports or metrics_port == cadvisor_port:
                raise ValueError(f"hosts[{idx}].items_api_metrics_port must differ from http and cadvisor ports")
            default_app_svc = "cloud-items-api" if host == "cloud-workload" else "items-api"
            app_svc = label(str(entry.get("items_api_service", default_app_svc)), f"hosts[{idx}].items_api_service")
            apps.append({
                "targets": [f"{authority}:{metrics_port}"],
                "labels": register("items-api", f"items-api-{host}", {"service": app_svc}),
            })

        if "shop-api" in profiles:
            raw_services = entry.get("shop_services")
            if not isinstance(raw_services, list) or not raw_services:
                raise ValueError(f"hosts[{idx}].shop_services must be a non-empty list when profile shop-api is enabled")
            used_shop_ports: set[str] = set()
            for s_idx, svc_entry in enumerate(raw_services):
                where = f"hosts[{idx}].shop_services[{s_idx}]"
                if not isinstance(svc_entry, dict):
                    raise ValueError(f"{where} must be a mapping")
                svc_name = label(str(svc_entry.get("service", "")), f"{where}.service")
                role_name = label(str(svc_entry.get("role", "")), f"{where}.role")
                s_port = validate_port(svc_entry.get("port", ""), f"{where}.port")
                if s_port in used_http_ports or s_port == cadvisor_port or s_port in used_shop_ports:
                    raise ValueError(f"{where}.port {s_port} collides with another port on {host}")
                used_shop_ports.add(s_port)
                tid = str(svc_entry.get("target_id", f"shop-api-{host}-{svc_name}"))
                shop_apps.append({
                    "targets": [f"{authority}:{s_port}"],
                    "labels": register("shop-api", tid, {"service": svc_name, "role": role_name}),
                })

        if "vpn-tcp" in profiles:
            vpn_port = validate_port(entry.get("vpn_tcp_port", "9100"), f"hosts[{idx}].vpn_tcp_port")
            vpn_node = label(str(entry.get("vpn_node", "vpn-tunnel")), f"hosts[{idx}].vpn_node")
            vpn_module = label(str(entry.get("vpn_module", "tcp_connect")), f"hosts[{idx}].vpn_module")
            vpn_tunnels.append({
                "targets": [f"{authority}:{vpn_port}"],
                "labels": register("vpn-tunnel", f"vpn-tunnel-{host}", {
                    "node": vpn_node,
                    "module": vpn_module,
                    "path": "tailscale",
                }),
            })

        if "node-public" in profiles:
            raw_pub_url = str(entry.get("public_node_metrics_url", "")).strip()
            if not raw_pub_url.startswith(("http://", "https://")) or any(ch.isspace() for ch in raw_pub_url):
                raise ValueError(f"hosts[{idx}].public_node_metrics_url must be a valid http:// or https:// URL")
            parsed_pub = urllib.parse.urlsplit(raw_pub_url)
            if not parsed_pub.hostname:
                raise ValueError(f"hosts[{idx}].public_node_metrics_url missing hostname")
            pub_port = parsed_pub.port or (443 if parsed_pub.scheme == "https" else 80)
            pub_host = f"[{parsed_pub.hostname}]" if ":" in parsed_pub.hostname else parsed_pub.hostname
            pub_path = parsed_pub.path or "/metrics/node"
            public_nodes.append({
                "targets": [f"{pub_host}:{pub_port}"],
                "labels": register("ec2-node-public", f"ec2-node-public-{host}", {
                    "path": "public",
                    "url_scheme": parsed_pub.scheme,
                    "url_path": pub_path,
                }),
            })

        if "postgres" in profiles:
            pg_port = validate_port(entry.get("postgres_exporter_port", "9187"), f"hosts[{idx}].postgres_exporter_port")
            pgs.append({
                "targets": [f"{authority}:{pg_port}"],
                "labels": register("postgres", f"postgres-{host}", {"service": "postgres"}),
            })

        if "icmp" in profiles:
            icmps.append({
                "targets": [authority.strip("[]")],
                "labels": register("icmp", f"icmp-{host}"),
            })

        if "snmp" in profiles:
            snmp_port = validate_port(entry.get("snmp_port", "161"), f"hosts[{idx}].snmp_port")
            snmp_module = label(str(entry.get("snmp_module", "ups_mib")), f"hosts[{idx}].snmp_module")
            snmps.append({
                "targets": [f"{authority}:{snmp_port}"],
                "labels": register("snmp", f"snmp-{host}", {"snmp_module": snmp_module}),
            })

        if "redfish" in profiles:
            redfish_port = validate_port(entry.get("redfish_port", "8000"), f"hosts[{idx}].redfish_port")
            redfishes.append({
                "targets": [f"{authority}:{redfish_port}"],
                "labels": register("redfish", f"redfish-{host}"),
            })

    job_map = [
        ("node", nodes),
        ("ec2-node-public", public_nodes),
        ("http", probes),
        ("vpn-tunnel", vpn_tunnels),
        ("cadvisor", containers),
        ("items-api", apps),
        ("shop-api", shop_apps),
        ("postgres", pgs),
        ("icmp", icmps),
        ("snmp", snmps),
        ("redfish", redfishes),
    ]
    result: dict[str, list[dict] | dict] = {
        "node.json": nodes,
        "http.json": probes,
        "cadvisor.json": containers,
        "items-api.json": apps,
        "icmp.json": icmps,
        "expected.rules.yml": inventory_rules(job_map, expected_containers),
    }
    if shop_apps:
        result["shop-api.json"] = shop_apps
    if vpn_tunnels:
        result["vpn-tunnel.json"] = vpn_tunnels
    if public_nodes:
        result["ec2-node-public.json"] = public_nodes
    if pgs:
        result["postgres.json"] = pgs
    if snmps:
        result["snmp.json"] = snmps
    if redfishes:
        result["redfish.json"] = redfishes
    return result


def build_targets(values: dict[str, str]) -> dict[str, list[dict] | dict]:
    """Build target files from a .env dict (backward-compatible entry point)."""
    return build_targets_from_inventory(env_to_inventory(values))


def inventory_rules(
    job_entries: list[tuple[str, list[dict]]],
    expected_containers: list[dict] | None = None,
) -> dict:
    """Recording rules listing expected targets and container services."""
    rules = []
    for job, entries in job_entries:
        for entry in entries:
            rules.append({
                "record": "moni:target_expected",
                "expr": "vector(1)",
                "labels": {"job": job, **entry["labels"]},
            })
    for container in expected_containers or []:
        rules.append({
            "record": "moni:container_expected",
            "expr": "vector(1)",
            "labels": container["labels"],
        })
    return {"groups": [{"name": "moni_inventory", "rules": rules}]}


def write_atomic(path: Path, text: str) -> None:
    descriptor, temp_path = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            stream.write(text)
        os.chmod(temp_path, 0o644)
        os.replace(temp_path, path)
    finally:
        if os.path.exists(temp_path):
            os.unlink(temp_path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventory-file", type=Path, default=None,
                        help="path to inventory.yml (preferred when present)")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env",
                        help="path to .env (legacy fallback when --inventory-file is omitted)")
    parser.add_argument("--output-dir", type=Path, default=ROOT / ".runtime/prometheus/targets")
    parser.add_argument("--dag-output", type=Path, default=ROOT / ".runtime/dag.json",
                        help="where to write the compiled topology (only when inventory has topology:)")
    args = parser.parse_args()
    dag = None
    try:
        if args.inventory_file is not None:
            inventory = read_inventory(args.inventory_file)
            targets = build_targets_from_inventory(inventory)
            dag = build_dag_from_inventory(inventory)
        else:
            targets = build_targets(read_env(args.env_file))
        args.output_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(args.output_dir, 0o755)
        for name, entries in targets.items():
            write_atomic(args.output_dir / name, json.dumps(entries, ensure_ascii=False, indent=2) + "\n")
        if dag is not None:
            args.dag_output.parent.mkdir(parents=True, exist_ok=True)
            write_atomic(args.dag_output, json.dumps(dag, ensure_ascii=False, indent=2) + "\n")
    except (OSError, ValueError) as exc:
        print(f"Render failed: {exc}", file=sys.stderr)
        return 1
    print(f"Rendered {len(targets['node.json'])} node target(s) to {args.output_dir}")
    if dag is not None:
        print(f"Compiled topology dag_version={dag['dag_version']} ({len(dag['nodes'])} nodes) to {args.dag_output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
