"""Automated repeated fault-injection & correlation benchmark harness (OPS-01 / EVD-01).

Runs Moni-Prototype scenarios N times (default N=20) under a uniform lifecycle:
    record t0 -> wait Prometheus alert -> read Engine history (episodes, incidents,
    notification_log) -> verify root/IMPACTED/cards -> recover -> wait until closed

Supports two execution modes:
- replay: deterministic in-memory evaluation running the real Correlation Engine,
          DAG compiler, parent-child anomaly chaining (ENG-01), and Notifier
          against all Hybrid Shoe Shop + Lab fault scenarios.
- live:   executes real fault drivers via root `demo.sh` against live Prometheus,
          Engine, and PostgreSQL across VM1, VM2, and EC2 t4g.micro.
"""

from __future__ import annotations

import argparse
from collections import defaultdict
import csv
from dataclasses import dataclass, asdict
from datetime import datetime, timezone
import importlib.util
import json
import math
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

ROOT = Path(__file__).resolve().parents[2]
WEBHOOK_DIR = ROOT / "src/engine"


def _ensure_webhook_imports() -> None:
    if str(WEBHOOK_DIR) not in sys.path:
        sys.path.insert(0, str(WEBHOOK_DIR))


@dataclass(frozen=True)
class ScenarioSpec:
    name: str
    driver: str
    theoretical_limit_s: float
    expected_roots: tuple[str, ...]
    expected_impacted: tuple[str, ...]
    expected_cards: int
    raw_alerts_count: int
    simulated_detect_s: float
    simulated_resolve_s: float
    description: str


SCENARIOS: dict[str, ScenarioSpec] = {
    "vpn_tunnel_cut": ScenarioSpec(
        name="vpn_tunnel_cut",
        driver="demo.sh vpn-cut (tailscale down on EC2; payment-mock public probe stays UP)",
        theoretical_limit_s=75.0,
        expected_roots=("vpn-tunnel",),
        expected_impacted=("catalog-api", "order-api", "public-catalog", "public-order"),
        expected_cards=1,
        raw_alerts_count=9,  # VpnTunnelDown, HostDown(ts), ExporterDown(node), ScrapePathLost(payment), 3x ServiceHttpDown(tailscale, L10), 2x ServiceHttpDown(public)
        simulated_detect_s=65.0,
        simulated_resolve_s=20.0,
        description="Tailscale VPN cut roots at vpn-tunnel with IMPACTED=[catalog-api, order-api] while payment-mock stays UP",
    ),
    "wan_slow": ScenarioSpec(
        name="wan_slow",
        driver="demo.sh wan-slow (tc qdisc add dev tailscale0 root netem delay 300ms on VM2)",
        theoretical_limit_s=960.0,
        expected_roots=("anomaly:catalog-api",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=2,  # HttpLatencyAnomaly@catalog-api + HttpLatencyAnomaly@order-api chained by ENG-01
        simulated_detect_s=880.0,
        simulated_resolve_s=60.0,
        description="300ms WAN delay on tailscale0 slows catalog-api then order-api; ENG-01 consolidates into 1 card",
    ),
    "db_outage": ScenarioSpec(
        name="db_outage",
        driver="demo.sh db-down (docker stop postgres on VM2)",
        theoretical_limit_s=75.0,
        expected_roots=("workload-db",),
        expected_impacted=("catalog-api", "order-api", "public-catalog", "public-order"),
        expected_cards=1,
        raw_alerts_count=4,  # WorkloadDatabaseDown, ContainerDown(postgres), ServiceHttpDown(catalog, order)
        simulated_detect_s=64.0,
        simulated_resolve_s=18.0,
        description="On-Prem PostgreSQL outage impacts catalog-api and order-api on EC2 in 1 card",
    ),
    "payment_fault": ScenarioSpec(
        name="payment_fault",
        driver="demo.sh payment-fault (POST /admin/fault error_rate=0.40 on payment-mock :9993)",
        theoretical_limit_s=360.0,
        expected_roots=("anomaly:payment-mock",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=2,  # ServiceSloFastBurn@payment-mock + ServiceSloFastBurn@order-api chained by ENG-01
        simulated_detect_s=240.0,
        simulated_resolve_s=65.0,
        description="payment-mock 5xx propagates SLO burn to order-api while catalog-api stays healthy; 1 card via ENG-01",
    ),
    "catalog_slow": ScenarioSpec(
        name="catalog_slow",
        driver="demo.sh catalog-slow (POST /admin/fault latency_ms=650 ttl_s=900 on catalog-api :9991)",
        theoretical_limit_s=960.0,
        expected_roots=("anomaly:catalog-api",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=2,  # HttpLatencyAnomaly@catalog-api + HttpLatencyAnomaly@order-api chained by ENG-01
        simulated_detect_s=885.0,
        simulated_resolve_s=60.0,
        description="catalog-api latency anomaly slows order-api within 180s; ENG-01 consolidates into 1 card",
    ),
    "payment_outage": ScenarioSpec(
        name="payment_outage",
        driver="demo.sh payment-down (docker stop payment-mock on EC2)",
        theoretical_limit_s=75.0,
        expected_roots=("payment-mock",),
        expected_impacted=("order-api", "public-order", "public-payment"),
        expected_cards=1,
        raw_alerts_count=4,  # ServiceHttpDown(payment-mock tailscale, public-payment livez/readyz) + ServiceSloFastBurn(order-api)
        simulated_detect_s=63.0,
        simulated_resolve_s=16.0,
        description="Partial blast radius: payment-mock crash impacts order-api while catalog-api remains healthy",
    ),
    "caddy_down": ScenarioSpec(
        name="caddy_down",
        driver="demo.sh caddy-down (systemctl stop caddy on EC2; services stay UP over Tailscale)",
        theoretical_limit_s=75.0,
        expected_roots=("cloud-ingress",),
        expected_impacted=("public-catalog", "public-order", "public-payment"),
        expected_cards=1,
        raw_alerts_count=7,  # ServiceHttpDown: /healthz + /{catalog,order,payment}/{readyz,livez}
        simulated_detect_s=64.0,
        simulated_resolve_s=18.0,
        description="L10: Caddy down roots at cloud-ingress; the 3 public endpoints are IMPACTED, no service card",
    ),
    "vm2_host_outage": ScenarioSpec(
        name="vm2_host_outage",
        driver="VM2 poweroff / network isolate",
        theoretical_limit_s=75.0,
        expected_roots=("workload-vm2",),
        expected_impacted=("cadvisor", "catalog-api", "gpu-0", "node-exporter", "order-api",
                           "public-catalog", "public-order", "workload-db"),
        expected_cards=1,
        raw_alerts_count=9,  # HostDown + WorkloadDB + 2 ExporterDown + 2 ContainerDown + 2 ServiceHttpDown(public) + SLO(order)
        simulated_detect_s=66.0,
        simulated_resolve_s=22.0,
        description="Full VM2 On-Prem outage consolidates all host, DB, and cross-site Cloud symptoms into 1 card",
    ),
    "disk_almost_full": ScenarioSpec(
        name="disk_almost_full",
        driver="demo.sh disk-full (deploy/vm2-workload/chaos/disktest.sh fill 95)",
        theoretical_limit_s=135.0,
        expected_roots=("anomaly:workload-vm2",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,
        simulated_detect_s=125.0,
        simulated_resolve_s=25.0,
        description="Loopback filesystem >= 90% disk usage on VM2",
    ),
    "host_high_cpu": ScenarioSpec(
        name="host_high_cpu",
        driver="demo.sh cpu-high (deploy/vm2-workload/chaos/cpu-load.sh -d 360)",
        theoretical_limit_s=315.0,
        expected_roots=("anomaly:workload-vm2",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,
        simulated_detect_s=285.0,
        simulated_resolve_s=35.0,
        description="Host CPU above 85% hysteresis threshold (rate[2m] + for: 3m, 6m load)",
    ),
    "cpu_usage_anomaly": ScenarioSpec(
        name="cpu_usage_anomaly",
        driver="demo.sh cpu-anomaly (cpu-load.sh -p 50 -d 1200)",
        theoretical_limit_s=960.0,
        expected_roots=("anomaly:workload-vm2",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,
        simulated_detect_s=870.0,
        simulated_resolve_s=60.0,
        description="Moderate ~55% CPU (< 85% static) triggers 6h z-score CpuUsageAnomaly (~14-15m)",
    ),
    "http_latency_anomaly": ScenarioSpec(
        name="http_latency_anomaly",
        driver="demo.sh latency-high (latency_ms=650, ttl_s=900 refreshed every 10m on catalog-api)",
        theoretical_limit_s=960.0,
        expected_roots=("anomaly:catalog-api",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=2,
        simulated_detect_s=885.0,
        simulated_resolve_s=60.0,
        description="Sustained p95 latency jump on catalog-api + order-api triggers 1 chained HttpLatencyAnomaly card",
    ),
    "http_traffic_anomaly": ScenarioSpec(
        name="http_traffic_anomaly",
        driver="demo.sh traffic-drop (stop traffic-gen for ~20m)",
        theoretical_limit_s=960.0,
        expected_roots=("anomaly:catalog-api",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=2,  # HttpTrafficAnomaly@catalog-api + HttpTrafficAnomaly@order-api chained by ENG-01
        simulated_detect_s=875.0,
        simulated_resolve_s=60.0,
        description="Traffic drop >50% below 6h baseline triggers chained HttpTrafficAnomaly (~14-15m)",
    ),
    "vpn_cut_with_cloud_down": ScenarioSpec(
        name="vpn_cut_with_cloud_down",
        driver="demo.sh vpn-and-cloud-down (tailscale down + EC2 services stop)",
        theoretical_limit_s=75.0,
        expected_roots=("cloud-workload", "vpn-tunnel"),
        expected_impacted=("catalog-api", "cloud-ingress", "order-api", "payment-mock",
                           "public-catalog", "public-order", "public-payment"),
        expected_cards=2,
        raw_alerts_count=6,
        simulated_detect_s=66.0,
        simulated_resolve_s=22.0,
        description="VPN cut simultaneous with real EC2 outage preserves DOWN via CloudWatch public_api and Caddy public probes",
    ),
    "gpu_lost": ScenarioSpec(
        name="gpu_lost",
        driver="demo.sh gpu-lost (gpu-sim POST /fault type=lost)",
        theoretical_limit_s=150.0,
        expected_roots=("gpu-0",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,  # GpuLost
        simulated_detect_s=135.0,
        simulated_resolve_s=20.0,
        description="GPU 0 falls off the bus (XID 79, series vanish) while VM2 stays up: root gpu-0 only",
    ),
    "gpu_overheat": ScenarioSpec(
        name="gpu_overheat",
        driver="demo.sh gpu-overheat (gpu-sim POST /fault type=fan)",
        theoretical_limit_s=420.0,
        expected_roots=("anomaly:gpu-0",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,  # GpuOverheat
        simulated_detect_s=330.0,
        simulated_resolve_s=120.0,
        description="Fan fault: GPU 0 temperature climbs past 85 degC, anomaly card at gpu-0",
    ),
    "gpu_ecc": ScenarioSpec(
        name="gpu_ecc",
        driver="demo.sh gpu-ecc (gpu-sim POST /fault type=ecc)",
        theoretical_limit_s=45.0,
        expected_roots=("anomaly:gpu-0",),
        expected_impacted=(),
        expected_cards=1,
        raw_alerts_count=1,  # GpuEccDoubleBit
        simulated_detect_s=20.0,
        simulated_resolve_s=600.0,
        description="Double-bit ECC error on GPU 0 (XID 48), anomaly card at gpu-0",
    ),
}


# t0 of GPU trials comes from gpu-sim (moni_gpu_sim_fault_active), like app_fault_active for the shop.
GPU_FAULT_TYPES = {"gpu_lost": "lost", "gpu_overheat": "fan", "gpu_ecc": "ecc"}


REPLAY_MODE = "replay (mô phỏng, không phải số đo lab)"
NA = ""          # not measured / not applicable
ERROR = "ERROR"  # measurement failed: never replaced by the expected value


@dataclass
class RunRecord:
    """One trial. Live values that could not be measured are ERROR or NA, never guessed."""
    scenario: str
    trial: int
    mode: str
    t0_iso: str
    alert_fired_at_iso: str
    engine_received_at_iso: str
    card_sent_at_iso: str
    recovering_at_iso: str
    resolved_at_iso: str
    detected: int
    detect_latency_s: object      # t0 -> alert firing
    fired_to_received_s: object
    received_to_sent_s: object
    t0_to_sent_s: object          # MTTD to the on-call person
    mttr_s: object                # t0 -> recovering_since
    close_s: object               # t0 -> resolved_at
    theoretical_limit_s: float
    within_limit: int
    expected_root: str
    observed_root: str
    root_correct: object
    expected_impacted: str
    observed_impacted: str
    impact_correct: object
    expected_cards: int
    observed_cards: object
    cards_correct: object
    moni_msgs_sent: object
    moni_msgs_edited: object
    raw_alerts: object            # new non-Watchdog episodes = messages plain Alertmanager would send
    joined_existing: int = 0
    reopened: int = 0
    dirty_start: int = 0
    measure_error: int = 0


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    rank = (len(ordered) - 1) * (p / 100.0)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return ordered[low]
    return ordered[low] + (ordered[high] - ordered[low]) * (rank - low)


def _iso_from_epoch(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _build_replay_topology(render_mod):
    inv_text = (ROOT / "deploy/inventories/inventory.example.yml").read_text(encoding="utf-8").replace("CHANGE_ME", "192.0.2.21")
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp) / "inventory.yml"
        p.write_text(inv_text, encoding="utf-8")
        inv = render_mod.read_inventory(p)
        dag_json = render_mod.build_dag_from_inventory(inv)
    return dag_json


def _load_render_targets():
    spec = importlib.util.spec_from_file_location("render_targets", ROOT / "src/tools/render_targets.py")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


def _build_scenario_alerts(spec: ScenarioSpec, trial: int, t0: float, spec_mod):
    """Build realistic normalized Alertmanager alert batches for a scenario."""
    t_alert = t0 + spec.simulated_detect_s - 0.2
    t_res = t_alert + spec.simulated_resolve_s
    s_res = _iso_from_epoch(t_res)

    def mk(alertname: str, fp: str, *, status: str = "firing", severity: str = "critical",
           moni_state: str = "down", offset_s: float = 0.0,
           extra_labels: dict | None = None, annotations: dict | None = None) -> dict:
        labels = {"alertname": alertname, "severity": severity, "moni_state": moni_state}
        if extra_labels:
            labels.update(extra_labels)
        return spec_mod.normalize_alert({
            "status": status,
            "fingerprint": f"{spec.name}-{trial}-{fp}",
            "startsAt": _iso_from_epoch(t_alert + offset_s),
            "endsAt": s_res if status == "resolved" else None,
            "labels": labels,
            "annotations": annotations or {},
        }, 0)

    # Each entry: (alertname, fp, labels, severity, moni_state, start_offset_s)
    if spec.name == "vpn_tunnel_cut":
        pairs = [
            ("VpnTunnelDown", "vpn", {"node": "vpn-tunnel"}, "warning", "down", 0.0),
            ("HostDown", "cld-icmp", {"host": "cloud-workload", "path": "tailscale", "job": "icmp"}, "critical", "down", 0.0),
            ("ExporterDown", "cld-node", {"host": "cloud-workload", "path": "tailscale", "job": "node"}, "warning", "unknown", 0.0),
            ("ScrapePathLost", "spl-pay", {"host": "cloud-workload", "service": "payment-mock", "node": "payment-mock", "path": "tailscale", "job": "shop-api"}, "warning", "unknown", 0.0),
            ("ServiceHttpDown", "cat-ts", {"host": "cloud-workload", "service": "catalog-api", "path": "tailscale", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-ts", {"host": "cloud-workload", "service": "order-api", "path": "tailscale", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "pay-ts", {"host": "cloud-workload", "service": "payment-mock", "path": "tailscale", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "public-catalog", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-pub", {"host": "cloud-workload", "service": "public-order", "path": "public", "job": "http"}, "critical", "down", 0.0),
        ]
    elif spec.name in ("wan_slow", "catalog_slow", "http_latency_anomaly"):
        pairs = [
            ("HttpLatencyAnomaly", "lat-cat", {"host": "cloud-workload", "service": "catalog-api", "role": "catalog", "job": "shop-api"}, "warning", "anomaly", -30.0),
            ("HttpLatencyAnomaly", "lat-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "warning", "anomaly", 0.0),
        ]
    elif spec.name == "db_outage":
        pairs = [
            ("WorkloadDatabaseDown", "pg", {"host": "workload-vm2", "service": "postgres", "job": "postgres"}, "critical", "down", 0.0),
            ("ContainerDown", "ctr-pg", {"host": "workload-vm2", "container_label_com_docker_compose_service": "postgres"}, "warning", "down", 0.0),
            ("ServiceHttpDown", "cat-readyz", {"host": "cloud-workload", "service": "public-catalog", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-readyz", {"host": "cloud-workload", "service": "public-order", "path": "public", "job": "http"}, "critical", "down", 0.0),
        ]
    elif spec.name == "payment_fault":
        pairs = [
            ("ServiceSloFastBurn", "slo-pay", {"host": "cloud-workload", "service": "payment-mock", "role": "payment", "job": "shop-api"}, "critical", "anomaly", -25.0),
            ("ServiceSloFastBurn", "slo-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "critical", "anomaly", 0.0),
        ]
    elif spec.name == "payment_outage":
        pairs = [
            ("ServiceHttpDown", "pay-ts", {"host": "cloud-workload", "service": "payment-mock", "path": "tailscale", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "pay-livez", {"host": "cloud-workload", "service": "public-payment", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "pay-readyz", {"host": "cloud-workload", "service": "public-payment", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceSloFastBurn", "slo-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "critical", "anomaly", 0.0),
        ]
    elif spec.name == "caddy_down":
        pairs = [("ServiceHttpDown", "ingress", {"host": "cloud-workload", "service": "cloud-ingress", "path": "public", "job": "http"}, "critical", "down", 0.0)]
        for role in ("catalog", "order", "payment"):
            for kind in ("readyz", "livez"):
                pairs.append(("ServiceHttpDown", f"{role}-{kind}", {"host": "cloud-workload", "service": f"public-{role}", "path": "public", "job": "http"}, "critical", "down", 0.0))
    elif spec.name == "vm2_host_outage":
        pairs = [
            ("HostDown", "icmp", {"host": "workload-vm2", "job": "icmp"}, "critical", "down", 0.0),
            ("WorkloadDatabaseDown", "pg", {"host": "workload-vm2", "service": "postgres", "job": "postgres"}, "critical", "down", 0.0),
            ("ExporterDown", "exp-node", {"host": "workload-vm2", "node": "node-exporter", "job": "node"}, "warning", "unknown", 0.0),
            ("ExporterDown", "exp-cad", {"host": "workload-vm2", "node": "cadvisor", "job": "cadvisor"}, "warning", "unknown", 0.0),
            ("ContainerDown", "ctr-pg", {"host": "workload-vm2", "container_label_com_docker_compose_service": "postgres"}, "warning", "down", 0.0),
            ("ContainerDown", "ctr-exp", {"host": "workload-vm2", "container_label_com_docker_compose_service": "postgres-exporter"}, "warning", "down", 0.0),
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "public-catalog", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-pub", {"host": "cloud-workload", "service": "public-order", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceSloFastBurn", "slo-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "critical", "anomaly", 0.0),
        ]
    elif spec.name == "disk_almost_full":
        pairs = [
            ("FilesystemAlmostFull", "disk", {"host": "workload-vm2", "job": "node"}, "warning", "anomaly", 0.0),
        ]
    elif spec.name == "host_high_cpu":
        pairs = [
            ("HostHighCpu", "cpu", {"host": "workload-vm2", "job": "node"}, "warning", "anomaly", 0.0),
        ]
    elif spec.name == "cpu_usage_anomaly":
        pairs = [
            ("CpuUsageAnomaly", "cpu-anom", {"host": "workload-vm2", "job": "node"}, "warning", "anomaly", 0.0),
        ]
    elif spec.name == "http_traffic_anomaly":
        pairs = [
            ("HttpTrafficAnomaly", "trf-cat", {"host": "cloud-workload", "service": "catalog-api", "role": "catalog", "job": "shop-api"}, "warning", "anomaly", -20.0),
            ("HttpTrafficAnomaly", "trf-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "warning", "anomaly", 0.0),
        ]
    elif spec.name == "vpn_cut_with_cloud_down":
        pairs = [
            ("VpnTunnelDown", "vpn", {"node": "vpn-tunnel"}, "warning", "down", 0.0),
            ("CloudVmStatusCheckFailed", "cw-ec2", {"node": "cloud-workload", "dimension_InstanceId": "i-0123456789abcdef0", "path": "public_api"}, "critical", "down", 0.0),
            ("HostDown", "cld-icmp", {"host": "cloud-workload", "path": "tailscale", "job": "icmp"}, "critical", "down", 0.0),
            ("ExporterDown", "cld-node", {"host": "cloud-workload", "path": "tailscale", "job": "node"}, "warning", "unknown", 0.0),
            ("ServiceHttpDown", "pay-pub", {"host": "cloud-workload", "service": "public-payment", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "public-catalog", "path": "public", "job": "http"}, "critical", "down", 0.0),
        ]
    elif spec.name == "gpu_lost":
        pairs = [("GpuLost", "gpu-lost", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0", "job": "gpu"}, "critical", "down", 0.0)]
    elif spec.name == "gpu_overheat":
        pairs = [("GpuOverheat", "gpu-hot", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0", "job": "gpu"}, "warning", "anomaly", 0.0)]
    elif spec.name == "gpu_ecc":
        pairs = [("GpuEccDoubleBit", "gpu-ecc", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0", "job": "gpu"}, "critical", "anomaly", 0.0)]
    else:
        raise ValueError(f"Unknown scenario {spec.name}")

    firing = [mk(n, fp, severity=sev, moni_state=ms, offset_s=off, extra_labels=lbl) for n, fp, lbl, sev, ms, off in pairs]
    resolved = [mk(n, fp, status="resolved", severity=sev, moni_state=ms, offset_s=off, extra_labels=lbl) for n, fp, lbl, sev, ms, off in pairs]
    return t_alert, t_res, firing, resolved


def run_replay_benchmark(scenarios: list[ScenarioSpec], n: int) -> list[RunRecord]:
    """Execute N deterministic replay iterations per scenario through the real Engine."""
    _ensure_webhook_imports()
    from core.dag import load_json as load_dag_json
    from delivery.metrics import Metrics
    from delivery.notifier import Notifier
    from delivery.payload import normalize_alert
    import engine as engine_mod
    from storage import store

    class SimClock:
        def __init__(self, initial: float) -> None:
            self.current = initial

        def now(self) -> float:
            return self.current

        def advance(self, seconds: float) -> float:
            self.current += seconds
            return self.current

    class SpyTelegram:
        def __init__(self, clock: SimClock) -> None:
            self.clock = clock
            self.calls: list[tuple[str, float]] = []
            self._next_id = 100

        def send(self, _chat_id: str, _text: str, reply_to=None) -> str:
            self._next_id += 1
            self.calls.append(("reply" if reply_to else "send", self.clock.now()))
            return str(self._next_id)

        def edit(self, _chat_id: str, _message_id: str, _text: str) -> None:
            self.calls.append(("edit", self.clock.now()))

    render_mod = _load_render_targets()
    dag_json = _build_replay_topology(render_mod)

    records: list[RunRecord] = []
    payload_mod = type("P", (), {"normalize_alert": staticmethod(normalize_alert)})

    with tempfile.TemporaryDirectory() as tmp:
        for spec in scenarios:
            for trial in range(1, n + 1):
                base_t0 = 1_765_000_000.0 + trial * 1000.0
                clock = SimClock(base_t0)
                tg = SpyTelegram(clock)
                notifier = Notifier(tg, chat_id="-100123", clock=clock, quiet=3.0)
                db_path = Path(tmp) / f"{spec.name}_{trial}.db"
                eng = engine_mod.Engine(
                    str(db_path),
                    clock=clock,
                    dag=load_dag_json(dag_json),
                    notifier=notifier,
                    metrics=Metrics(),
                )
                t_alert, t_res, firing, resolved = _build_scenario_alerts(spec, trial, base_t0, payload_mod)

                clock.current = t_alert
                _, http_code = eng.process(f"{spec.name}-{trial}", firing)
                send_calls = [ts for kind, ts in tg.calls if kind == "send"]
                card_ts = send_calls[0] if send_calls else t_alert

                conn = store.connect(str(db_path))
                try:
                    open_incs = store.open_incidents(conn)
                    open_roots = tuple(sorted(inc["root_cause"] for inc in open_incs))
                    impacted_set: set[str] = set()
                    for inc in open_incs:
                        raw_br = inc.get("blast_radius") if "blast_radius" in inc else inc.get("blast_radius_json")
                        br = json.loads(raw_br) if isinstance(raw_br, str) else (raw_br or {})
                        impacted_set.update(br.get("impacted", []))
                    obs_impacted = tuple(sorted(impacted_set))
                    obs_cards = len(open_incs)
                finally:
                    conn.close()

                clock.current = t_res
                eng.process(f"{spec.name}-{trial}-res", resolved)
                clock.advance(4.0)
                eng.tick()

                detected = 1 if (http_code == 200 and len(send_calls) >= 1) else 0
                detect_latency = round(t_alert - base_t0, 3) if detected else 0.0
                t0_to_sent = round(card_ts - base_t0, 3) if detected else NA
                within_limit = 1 if (detected and detect_latency <= spec.theoretical_limit_s) else 0
                root_ok = 1 if (open_roots == tuple(sorted(spec.expected_roots))) else 0
                impact_ok = 1 if (obs_impacted == tuple(sorted(spec.expected_impacted))) else 0
                cards_ok = 1 if (obs_cards == spec.expected_cards) else 0

                moni_msgs = sum(1 for kind, _ in tg.calls if kind in ("send", "reply"))
                moni_edits = sum(1 for kind, _ in tg.calls if kind == "edit")

                records.append(RunRecord(
                    scenario=spec.name,
                    trial=trial,
                    mode=REPLAY_MODE,
                    t0_iso=_iso_from_epoch(base_t0),
                    alert_fired_at_iso=_iso_from_epoch(t_alert),
                    engine_received_at_iso=_iso_from_epoch(t_alert),
                    card_sent_at_iso=_iso_from_epoch(card_ts),
                    recovering_at_iso=NA,
                    resolved_at_iso=_iso_from_epoch(t_res),
                    detected=detected,
                    detect_latency_s=detect_latency,
                    fired_to_received_s=0.0,
                    received_to_sent_s=round(card_ts - t_alert, 3),
                    t0_to_sent_s=t0_to_sent,
                    mttr_s=NA,
                    close_s=NA,
                    theoretical_limit_s=spec.theoretical_limit_s,
                    within_limit=within_limit,
                    expected_root=",".join(spec.expected_roots),
                    observed_root=",".join(open_roots),
                    root_correct=root_ok,
                    expected_impacted=",".join(spec.expected_impacted),
                    observed_impacted=",".join(obs_impacted),
                    impact_correct=impact_ok,
                    expected_cards=spec.expected_cards,
                    observed_cards=obs_cards,
                    cards_correct=cards_ok,
                    moni_msgs_sent=moni_msgs,
                    moni_msgs_edited=moni_edits,
                    raw_alerts=len(firing),
                ))
    return records


# ---- Live lab runner ---------------------------------------------------------

def _http_json(url: str, *, method: str = "GET", body: dict | None = None,
               headers: dict | None = None, timeout: float = 5.0) -> tuple[int, dict]:
    raw = json.dumps(body).encode("utf-8") if body is not None else None
    req_headers = dict(headers or {})
    if raw is not None:
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=raw, headers=req_headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return int(resp.status), json.loads(resp.read().decode("utf-8"))


def _prom_query(prom_url: str, expr: str) -> list[dict]:
    qs = urllib.parse.urlencode({"query": expr})
    _, data = _http_json(f"{prom_url.rstrip('/')}/api/v1/query?{qs}")
    return data.get("data", {}).get("result", [])


def _wait_prom_metric(prom_url: str, expr: str, expected_val: float, timeout_s: float) -> float:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        results = _prom_query(prom_url, expr)
        for sample in results:
            try:
                if float(sample["value"][1]) == expected_val:
                    return time.time()
            except (KeyError, IndexError, ValueError):
                pass
        time.sleep(2.0)
    raise TimeoutError(f"Timed out waiting for {expr} == {expected_val}")


def _wait_alert_firing(prom_url: str, alertname: str, timeout_s: float) -> float:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        results = _prom_query(prom_url, f'ALERTS{{alertname="{alertname}",alertstate="firing"}}')
        if results:
            return time.time()
        time.sleep(2.0)
    raise TimeoutError(f"Timed out waiting for alert {alertname} firing")


def _resolve_fault_token_file(args) -> tuple[str | None, bool]:
    """Return (path_to_token_file, is_temp_file) without putting secret on CLI argv (SEC-08)."""
    token_file = getattr(args, "fault_token_file", None)
    if token_file:
        p = Path(token_file)
        if not p.is_file():
            raise ValueError(f"--fault-token-file does not exist: {p}")
        return str(p.resolve()), False
    raw_tok = getattr(args, "fault_token", "")
    if raw_tok:
        fd, tmp_path = tempfile.mkstemp(prefix="moni-fault-tok-")
        os.chmod(tmp_path, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(raw_tok.strip() + "\n")
        return tmp_path, True
    return None, False


def _invoke_demo_sh(scenario: str, action: str, args, *, dry_run: bool = False) -> None:
    """Delegate live fault injection and recovery to the unified root demo.sh CLI."""
    cmd = [
        "bash",
        str(ROOT / "demo.sh"),
        "--vm2-ssh",
        args.vm2_ssh,
        "--ec2-ssh",
        args.ec2_ssh,
        "--prom-url",
        args.prom_url,
    ]
    if getattr(args, "admin_url", ""):
        cmd.extend(["--admin-url", args.admin_url])
    if dry_run:
        cmd.append("--dry-run")
    cmd.extend([scenario, action])
    env = dict(os.environ)
    tok_path, is_tmp = _resolve_fault_token_file(args)
    try:
        if tok_path:
            env["CLOUD_FAULT_TOKEN_FILE"] = tok_path
            env.pop("CLOUD_FAULT_TOKEN", None)
            env.pop("WORKLOAD_FAULT_TOKEN", None)
        env["MONI_SKIP_TEST_WINDOW"] = "1"  # the benchmark writes test_windows itself
        subprocess.run(cmd, cwd=ROOT, env=env, check=True)
    finally:
        if is_tmp and tok_path:
            try:
                os.remove(tok_path)
            except OSError:
                pass


class MeasureError(Exception):
    """The lab could not be measured (DB or Prometheus unreachable, bad answer)."""


def _ts(epoch: float) -> str:
    return f"to_timestamp({float(epoch):.3f})"


def _epoch(value) -> float | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).replace("Z", "+00:00")
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    return datetime.fromisoformat(text).timestamp()


# Postgres on VM1 asks for a password even on the local socket (--auth-local=scram-sha-256).
# The password is read inside the container, never put on the host command line; -w makes
# psql fail at once instead of prompting. SQL is sent on stdin.
PSQL_IN_CONTAINER = ('PGPASSWORD="$POSTGRES_PASSWORD" exec psql -w -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 -At')


class LiveDb:
    """Engine history on VM1, read with psql inside the ``postgres`` container.

    User, database and password come from the container's own environment
    (PSQL_IN_CONTAINER); ``.env`` is only passed to docker compose. Any failure
    raises MeasureError; callers record ERROR instead of an expected value.
    """

    def __init__(self, env_file: Path, docker: str = "sudo docker"):
        self.env_file = str(env_file)
        self.docker = docker.split()

    def _psql(self, sql: str) -> str:
        cmd = self.docker + [
            "compose", "--env-file", self.env_file, "-f", "deploy/vm1-monitoring/compose.yaml",
            "exec", "-T", "-e", "PGCONNECT_TIMEOUT=5", "postgres", "sh", "-c", PSQL_IN_CONTAINER,
        ]
        try:
            res = subprocess.run(cmd, input=sql, cwd=ROOT, capture_output=True, text=True, check=True, timeout=20)
        except (OSError, subprocess.SubprocessError) as exc:
            raise MeasureError(f"psql lỗi: {type(exc).__name__}") from None
        return res.stdout.strip()

    def _json(self, sql: str):
        out = self._psql(sql)
        try:
            return json.loads(out or "null")
        except ValueError:
            raise MeasureError("psql trả về dữ liệu không phải JSON") from None

    # -- test_windows (E1) -------------------------------------------------------

    def open_window(self, run_id: str, scenario: str, trial: int, started_at: float) -> int:
        out = self._psql(
            "INSERT INTO test_windows (run_id, scenario, trial, started_at) VALUES ("
            f"{_sql_text(run_id)}, {_sql_text(scenario)}, {int(trial)}, {_ts(started_at)}) RETURNING id")
        try:
            return int(out.splitlines()[0])
        except (IndexError, ValueError):
            raise MeasureError("không đọc được id của test_windows") from None

    def close_window(self, window_id: int, ended_at: float) -> None:
        self._psql(f"UPDATE test_windows SET ended_at = {_ts(ended_at)} WHERE id = {int(window_id)}")

    # -- measurements (C2) -------------------------------------------------------

    def trial_incidents(self, since: float) -> list[dict]:
        cutoff = _ts(since)
        return self._json(
            "SELECT coalesce(json_agg(json_build_object("
            "'id', i.id, 'root', i.root_cause, 'br', i.blast_radius_json, 'status', i.status,"
            f"'joined_existing', i.created_at < {cutoff},"
            "'recovering_since', i.recovering_since, 'resolved_at', i.resolved_at) ORDER BY i.id), '[]'::json)"
            f" FROM incidents i WHERE i.created_at >= {cutoff} OR EXISTS ("
            " SELECT 1 FROM incident_episodes ie JOIN episodes e ON e.id = ie.episode_id"
            f" WHERE ie.incident_id = i.id AND e.alertname <> 'Watchdog' AND e.first_received_at >= {cutoff})") or []

    def first_received(self, alertname: str, since: float):
        return self._json(
            "SELECT to_json(min(first_received_at)) FROM episodes"
            f" WHERE alertname = {_sql_text(alertname)} AND first_received_at >= {_ts(since)}")

    def first_card_sent(self, incident_ids: list[int], since: float):
        if not incident_ids:
            return None
        ids = ",".join(str(int(i)) for i in incident_ids)
        return self._json(
            "SELECT to_json(min(sent_at)) FROM notification_log"
            f" WHERE action = 'send' AND ok AND incident_id IN ({ids}) AND sent_at >= {_ts(since)}")

    def message_counts(self, since: float, until: float) -> dict:
        window = f"sent_at >= {_ts(since)} AND sent_at <= {_ts(until)}"
        row = self._json(
            "SELECT json_build_object("
            f"'sent', (SELECT count(*) FROM notification_log WHERE action = 'send' AND ok AND {window}),"
            f"'edited', (SELECT count(*) FROM notification_log WHERE action = 'edit' AND ok AND {window}),"
            "'raw', (SELECT count(*) FROM episodes WHERE alertname <> 'Watchdog'"
            f" AND first_received_at >= {_ts(since)} AND first_received_at <= {_ts(until)}))")
        if not isinstance(row, dict):
            raise MeasureError("không đếm được tin nhắn")
        return row

    def open_incident_count(self) -> int:
        out = self._psql("SELECT count(*) FROM incidents WHERE status = 'open'")
        try:
            return int(out)
        except ValueError:
            raise MeasureError("không đếm được incident đang mở") from None


def _sql_text(value: str) -> str:
    return "'" + str(value).replace("'", "''") + "'"


class LiveDeps:
    """Everything run_live_trial touches in the lab; tests pass fakes."""

    def __init__(self, args, db=None):
        self.args = args
        self.db = db or LiveDb(Path(getattr(args, "env_file", ROOT / ".env")))

    def now(self) -> float:
        return time.time()

    def sleep(self, seconds: float) -> None:
        time.sleep(seconds)

    def demo(self, scenario: str, action: str) -> None:
        _invoke_demo_sh(scenario, action, self.args)

    def wait_metric(self, expr: str, timeout_s: float) -> float:
        return _wait_prom_metric(self.args.prom_url, expr, 1.0, timeout_s)

    def wait_alert(self, alertname: str, timeout_s: float) -> float:
        return _wait_alert_firing(self.args.prom_url, alertname, timeout_s)

    def firing_alertnames(self) -> list[str]:
        try:
            results = _prom_query(self.args.prom_url, 'ALERTS{alertstate="firing"}')
        except (OSError, ValueError) as exc:
            raise MeasureError(f"Prometheus lỗi: {type(exc).__name__}") from None
        return [r.get("metric", {}).get("alertname", "") for r in results]


def _live_wait_timeout_s(spec: ScenarioSpec) -> float:
    """Allow at least +60s slack for short rules and +15% slack (e.g. 18.4m) for 15m anomaly rules."""
    return spec.theoretical_limit_s + max(60.0, round(spec.theoretical_limit_s * 0.15, 1))


def _recovery_hold_s() -> float:
    try:
        return float(os.environ.get("MONI_RECOVERY_HOLD", "900"))
    except ValueError:
        return 900.0


ALERT_MAP = {
    "vpn_tunnel_cut": "VpnTunnelDown",
    "wan_slow": "HttpLatencyAnomaly",
    "db_outage": "WorkloadDatabaseDown",
    "payment_fault": "ServiceSloFastBurn",
    "catalog_slow": "HttpLatencyAnomaly",
    "payment_outage": "ServiceHttpDown",
    "vm2_host_outage": "HostDown",
    "disk_almost_full": "FilesystemAlmostFull",
    "host_high_cpu": "HostHighCpu",
    "cpu_usage_anomaly": "CpuUsageAnomaly",
    "http_latency_anomaly": "HttpLatencyAnomaly",
    "http_traffic_anomaly": "HttpTrafficAnomaly",
    "vpn_cut_with_cloud_down": "VpnTunnelDown",
    "gpu_lost": "GpuLost",
    "gpu_overheat": "GpuOverheat",
    "gpu_ecc": "GpuEccDoubleBit",
}

TRIAL_SLACK_S = 5.0     # incidents/episodes from t0 - 5 s belong to the trial
SETTLE_S = 8.0          # Alertmanager -> Engine -> Telegram after the alert fires
POLL_S = 15.0
COOLDOWN_MAX_S = 45 * 60


def _incident_summary(items: list[dict]) -> tuple[tuple[str, ...], tuple[str, ...]]:
    roots = tuple(sorted(str(it["root"]) for it in items))
    impacted: set[str] = set()
    for it in items:
        br = it.get("br") or {}
        if isinstance(br, str):
            br = json.loads(br)
        impacted.update(br.get("impacted", []))
    return roots, tuple(sorted(impacted))


def _span(start, end):
    return round(end - start, 3) if start is not None and end is not None else NA


def run_live_trial(spec: ScenarioSpec, trial: int, args, deps: LiveDeps | None = None,
                   run_id: str = "", dirty_start: int = 0) -> RunRecord:
    """One real end-to-end fault/recovery cycle in the 3-VM lab via demo.sh."""
    if spec.name == "vm2_host_outage":
        raise ValueError("Live automated toggle unsupported for vm2_host_outage (power off VM2 manually)")
    has_token = bool(getattr(args, "fault_token_file", None) or getattr(args, "fault_token", "")
                     or getattr(args, "ec2_ssh", ""))
    if spec.name in ("payment_fault", "catalog_slow", "http_latency_anomaly") and not has_token:
        raise ValueError(f"--fault-token-file (or --ec2-ssh with .env) is required for live {spec.name}")
    deps = deps or LiveDeps(args)
    db = deps.db
    target_alert = ALERT_MAP[spec.name]
    errors: list[str] = []

    t0 = deps.now()
    window_id = None
    try:
        window_id = db.open_window(run_id or f"bench-{int(t0)}", spec.name, trial, t0)
    except MeasureError as exc:
        errors.append(f"test_windows: {exc}")

    detected = 0
    t_alert = None
    items: list[dict] | None = None
    received = sent = recovering = resolved = None
    counts = None
    reopened = 0
    try:
        try:
            deps.demo(spec.name, "start")
            if spec.name == "payment_fault":
                t0 = deps.wait_metric('app_fault_active{type="error_rate"}', 45.0)
            elif spec.name in ("catalog_slow", "http_latency_anomaly"):
                t0 = deps.wait_metric('app_fault_active{type="latency"}', 45.0)
            elif spec.name in GPU_FAULT_TYPES:
                t0 = deps.wait_metric(
                    f'moni_gpu_sim_fault_active{{type="{GPU_FAULT_TYPES[spec.name]}"}}', 45.0)
            since = t0 - TRIAL_SLACK_S
            try:
                t_alert = deps.wait_alert(target_alert, _live_wait_timeout_s(spec))
                detected = 1
            except TimeoutError:
                detected = 0
            if detected:
                deps.sleep(SETTLE_S)
                try:
                    items = db.trial_incidents(since)
                    received = _epoch(db.first_received(target_alert, since))
                    sent = _epoch(db.first_card_sent([int(i["id"]) for i in items], since))
                except MeasureError as exc:
                    errors.append(str(exc))
                    items = None
        finally:
            deps.demo(spec.name, "stop")

        # Recovery: wait until every incident of the trial is closed.
        since = t0 - TRIAL_SLACK_S
        deadline = deps.now() + _recovery_hold_s() + 600.0
        seen_resolved: set = set()
        last: list[dict] = items or []
        while not errors:
            try:
                last = db.trial_incidents(since)
            except MeasureError as exc:
                errors.append(str(exc))
                break
            for it in last:
                if it.get("status") == "resolved":
                    seen_resolved.add(it["id"])
                elif it["id"] in seen_resolved:
                    reopened = 1
            if all(it.get("status") == "resolved" for it in last) or deps.now() >= deadline:
                break
            deps.sleep(POLL_S)
        if last and not errors:
            rec = [_epoch(it.get("recovering_since")) for it in last if it.get("recovering_since")]
            res = [_epoch(it.get("resolved_at")) for it in last if it.get("resolved_at")]
            recovering = min(rec) if rec else None
            if res and len(res) == len(last):
                resolved = max(res)
        if not errors:
            try:
                counts = db.message_counts(since, resolved if resolved is not None else deps.now())
            except MeasureError as exc:
                errors.append(str(exc))
    finally:
        if window_id is not None:
            try:
                db.close_window(window_id, deps.now())
            except MeasureError as exc:
                errors.append(f"test_windows: {exc}")

    error = bool(errors) or (detected and items is None)
    for msg in errors:
        sys.stderr.write(f"[ERROR] {spec.name} #{trial}: không đo được: {msg}\n")
    latency = round(max(0.0, t_alert - t0), 3) if detected else NA
    within_limit = 1 if (detected and latency <= spec.theoretical_limit_s) else 0
    if items is not None and not error:
        obs_roots, obs_imp = _incident_summary(items)
        obs_cards = len(items)
        root_ok = 1 if obs_roots == tuple(sorted(spec.expected_roots)) else 0
        impact_ok = 1 if obs_imp == tuple(sorted(spec.expected_impacted)) else 0
        cards_ok = 1 if obs_cards == spec.expected_cards else 0
        observed_root, observed_imp = ",".join(obs_roots), ",".join(obs_imp)
        joined = 1 if any(it.get("joined_existing") for it in items) else 0
    elif error:
        observed_root = observed_imp = obs_cards = ERROR
        root_ok = impact_ok = cards_ok = NA
        joined = 0
    else:  # not detected: nothing to compare
        observed_root, observed_imp, obs_cards = "none", "", 0
        root_ok = impact_ok = cards_ok = 0
        joined = 0
    iso = lambda ts: _iso_from_epoch(ts) if ts is not None else (ERROR if error else NA)  # noqa: E731
    return RunRecord(
        scenario=spec.name,
        trial=trial,
        mode="live",
        t0_iso=_iso_from_epoch(t0),
        alert_fired_at_iso=iso(t_alert),
        engine_received_at_iso=iso(received),
        card_sent_at_iso=iso(sent),
        recovering_at_iso=iso(recovering),
        resolved_at_iso=iso(resolved),
        detected=detected,
        detect_latency_s=latency,
        fired_to_received_s=_span(t_alert, received),
        received_to_sent_s=_span(received, sent),
        t0_to_sent_s=_span(t0, sent),
        mttr_s=_span(t0, recovering),
        close_s=_span(t0, resolved),
        theoretical_limit_s=spec.theoretical_limit_s,
        within_limit=within_limit,
        expected_root=",".join(spec.expected_roots),
        observed_root=observed_root,
        root_correct=root_ok,
        expected_impacted=",".join(spec.expected_impacted),
        observed_impacted=observed_imp,
        impact_correct=impact_ok,
        expected_cards=spec.expected_cards,
        observed_cards=obs_cards,
        cards_correct=cards_ok,
        moni_msgs_sent=counts["sent"] if counts else (ERROR if error else NA),
        moni_msgs_edited=counts["edited"] if counts else (ERROR if error else NA),
        raw_alerts=counts["raw"] if counts else (ERROR if error else NA),
        joined_existing=joined,
        reopened=reopened,
        dirty_start=dirty_start,
        measure_error=1 if error else 0,
    )


def wait_cooldown(deps: LiveDeps, min_s: float, max_s: float = COOLDOWN_MAX_S,
                  prev_resolved: float | None = None) -> int:
    """Wait until no incident is open and only Watchdog fires, at least min_s.

    ENG-10: also wait until prev_resolved + RECOVERY_HOLD + 30 s, otherwise the same
    signal on the same root is grouped into the previous incident as a flap.
    Returns 1 (dirty start) when max_s passes first; the next trial runs anyway.
    """
    start = deps.now()
    hold_until = prev_resolved + _recovery_hold_s() + 30.0 if prev_resolved is not None else None
    while True:
        elapsed = deps.now() - start
        if hold_until is not None and deps.now() < hold_until:
            deps.sleep(min(POLL_S, hold_until - deps.now()))
            continue
        try:
            clean = (deps.db.open_incident_count() == 0
                     and all(name == "Watchdog" for name in deps.firing_alertnames()))
        except MeasureError as exc:
            sys.stderr.write(f"[WARNING] cooldown: không kiểm được trạng thái lab: {exc}\n")
            clean = False
        if clean and elapsed >= min_s:
            return 0
        if elapsed >= max_s:
            sys.stderr.write("[WARNING] cooldown: hết 45 phút vẫn còn sự cố/alert, chạy tiếp (dirty_start=1)\n")
            return 1
        deps.sleep(POLL_S)


def run_live_benchmark(selected: list[ScenarioSpec], n: int, args, deps: LiveDeps | None = None) -> list[RunRecord]:
    deps = deps or LiveDeps(args)
    run_id = f"bench-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    records: list[RunRecord] = []
    first = True
    for spec in selected:
        for trial in range(1, n + 1):
            prev = _epoch(records[-1].resolved_at_iso) if records and records[-1].resolved_at_iso not in (NA, ERROR) else None
            dirty = 0 if first else wait_cooldown(deps, args.cooldown, prev_resolved=prev)
            first = False
            records.append(run_live_trial(spec, trial, args, deps, run_id=run_id, dirty_start=dirty))
    return records


def _numbers(values) -> list[float]:
    return [float(v) for v in values if isinstance(v, (int, float)) and not isinstance(v, bool)]


def _pct(values, p):
    nums = _numbers(values)
    return round(percentile(nums, p), 2) if nums else NA


def summarize(records: list[RunRecord]) -> list[dict]:
    by_scenario: dict[str, list[RunRecord]] = defaultdict(list)
    for rec in records:
        by_scenario[rec.scenario].append(rec)

    rows = []
    for scenario_name, group in by_scenario.items():
        n = len(group)
        valid = [r for r in group if not r.measure_error]
        nv = len(valid)
        detected = sum(r.detected for r in group)
        latencies = [r.detect_latency_s for r in group if r.detected]
        root_ok = sum(1 for r in valid if r.root_correct == 1)
        impact_ok = sum(1 for r in valid if r.impact_correct == 1)
        cards_ok = sum(1 for r in valid if r.cards_correct == 1)
        within = sum(r.within_limit for r in group)
        sent = _numbers(r.moni_msgs_sent for r in valid)
        raw = _numbers(r.raw_alerts for r in valid)
        moni_avg = round(sum(sent) / len(sent), 2) if sent else NA
        raw_avg = round(sum(raw) / len(raw), 2) if raw else NA
        reduction = (round((raw_avg - moni_avg) / raw_avg * 100.0, 1)
                     if sent and raw and raw_avg > 0 else NA)
        acc = (lambda k: round(k / nv * 100.0, 1) if nv else NA)
        rows.append({
            "scenario": scenario_name,
            "mode": group[0].mode,
            "n": n,
            "measure_errors": n - nv,
            "detected": detected,
            "detection_rate_pct": round((detected / n) * 100.0, 1),
            "detect_median_s": round(statistics.median(_numbers(latencies)), 2) if _numbers(latencies) else NA,
            "detect_p95_s": _pct(latencies, 95.0),
            "t0_to_sent_p50_s": _pct((r.t0_to_sent_s for r in group), 50.0),
            "t0_to_sent_p90_s": _pct((r.t0_to_sent_s for r in group), 90.0),
            "t0_to_sent_max_s": _pct((r.t0_to_sent_s for r in group), 100.0),
            "mttr_p50_s": _pct((r.mttr_s for r in group), 50.0),
            "mttr_p90_s": _pct((r.mttr_s for r in group), 90.0),
            "mttr_max_s": _pct((r.mttr_s for r in group), 100.0),
            "theoretical_limit_s": group[0].theoretical_limit_s,
            "within_limit_pct": round((within / n) * 100.0, 1),
            "moni_msgs_sent_total": int(sum(sent)),
            "raw_alerts_total": int(sum(raw)),
            "moni_msgs_per_incident": moni_avg,
            "raw_alerts_per_incident": raw_avg,
            "noise_reduction_pct": reduction,
            "root_correct": root_ok,
            "root_accuracy_pct": acc(root_ok),
            "impact_correct": impact_ok,
            "impact_accuracy_pct": acc(impact_ok),
            "cards_correct": cards_ok,
            "cards_accuracy_pct": acc(cards_ok),
            "valid": nv,
            "reopened": sum(r.reopened for r in group),
            "dirty_starts": sum(r.dirty_start for r in group),
        })
    return rows


def _cell(value, suffix=""):
    return "NA" if value == NA else f"{value}{suffix}"


def render_markdown_table(summary_rows: list[dict]) -> str:
    modes = sorted({r["mode"] for r in summary_rows})
    lines = [f"Chế độ: {', '.join(modes)}", ""]
    header = (
        "| Kịch bản | N | Lỗi đo | Tỷ lệ phát hiện | t0→thẻ p50 / p90 / max (s) | MTTR p50 / p90 / max (s) | "
        "Trần lý thuyết (s) | Tin Moni gửi | Alert thô | Giảm nhiễu | Gốc đúng | IMPACTED đúng | Đúng số thẻ | Mở lại |"
    )
    sep = "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    lines += [header, sep]
    for r in summary_rows:
        nv = r["valid"]
        lines.append(
            f"| `{r['scenario']}` | {r['n']} | {r['measure_errors']} | {r['detection_rate_pct']}% | "
            f"{_cell(r['t0_to_sent_p50_s'])} / {_cell(r['t0_to_sent_p90_s'])} / {_cell(r['t0_to_sent_max_s'])} | "
            f"{_cell(r['mttr_p50_s'])} / {_cell(r['mttr_p90_s'])} / {_cell(r['mttr_max_s'])} | "
            f"{r['theoretical_limit_s']} | {r['moni_msgs_sent_total']} | {r['raw_alerts_total']} | "
            f"{_cell(r['noise_reduction_pct'], '%')} | {r['root_correct']}/{nv} ({_cell(r['root_accuracy_pct'], '%')}) | "
            f"{r['impact_correct']}/{nv} ({_cell(r['impact_accuracy_pct'], '%')}) | "
            f"{r['cards_correct']}/{nv} ({_cell(r['cards_accuracy_pct'], '%')}) | {r['reopened']} |"
        )
    return "\n".join(lines) + "\n"


def write_csv(records: list[RunRecord], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fields = list(RunRecord.__dataclass_fields__.keys())
    with path.open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=fields)
        writer.writeheader()
        for r in records:
            writer.writerow(asdict(r))


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("replay", "live"), default="replay")
    parser.add_argument("--n", type=int, default=20, help="Trials per scenario (default: 20)")
    parser.add_argument("--scenarios", default="all", help="Comma-separated scenario names or 'all'")
    parser.add_argument("--csv-out", type=Path, default=None, help="Output path for per-trial CSV")
    parser.add_argument("--md-out", type=Path, default=None, help="Output path for Markdown summary table")
    parser.add_argument("--prom-url", default="http://127.0.0.1:9090")
    parser.add_argument("--admin-url", default="", help="Optional override fault admin URL")
    parser.add_argument("--fault-token-file", type=Path, default=None, help="Path to 0600 file containing fault token (SEC-08)")
    parser.add_argument("--fault-token", default="", help="Deprecated: inline fault token (exposes secret in ps; use --fault-token-file)")
    parser.add_argument("--vm2-ssh", default="moni@workload-vm2")
    parser.add_argument("--ec2-ssh", default="ubuntu@cloud-workload")
    parser.add_argument("--env-file", type=Path, default=ROOT / ".env",
                        help="VM1 .env: POSTGRES_USER/POSTGRES_DB for the Engine history (live)")
    parser.add_argument("--cooldown", type=float, default=300.0,
                        help="Minimum rest between live trials in seconds (max 45 min)")
    args = parser.parse_args()
    if args.fault_token:
        sys.stderr.write(
            "[WARNING] SEC-08: --fault-token exposes the secret on process command line (ps); "
            "use --fault-token-file <path> instead.\n"
        )

    if args.n < 1:
        raise SystemExit("--n must be >= 1")
    if args.scenarios == "all":
        selected = list(SCENARIOS.values())
    else:
        names = [s.strip() for s in args.scenarios.split(",") if s.strip()]
        unknown = [s for s in names if s not in SCENARIOS]
        if unknown:
            raise SystemExit(f"Unknown scenario(s): {unknown}")
        selected = [SCENARIOS[name] for name in names]

    if args.mode == "replay":
        records = run_replay_benchmark(selected, args.n)
    else:
        records = run_live_benchmark(selected, args.n, args)

    if args.csv_out is not None:
        write_csv(records, args.csv_out)
    summary = summarize(records)
    table = render_markdown_table(summary)
    errors = sum(r["measure_errors"] for r in summary)
    if errors:
        table += f"\nSố lần thử lỗi đo (không tính vào tỉ lệ đúng): {errors}\n"
    if args.md_out is not None:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(table, encoding="utf-8")
    sys.stdout.write(table)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
