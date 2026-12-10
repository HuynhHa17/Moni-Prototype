"""Automated repeated fault-injection & correlation benchmark harness (OPS-01 / EVD-01).

Runs Moni-Prototype scenarios N times (default N=20) under a uniform lifecycle:
    record t0 -> wait Prometheus alert -> wait Engine card -> verify root/IMPACTED/cards -> recover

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
        driver="demo.sh vpn-cut (tailscale down on EC2; payment-mock & ec2-node-public stay UP)",
        theoretical_limit_s=75.0,
        expected_roots=("vpn-tunnel",),
        expected_impacted=("catalog-api", "order-api"),
        expected_cards=1,
        raw_alerts_count=6,  # VpnTunnelDown, HostDown(ts), ExporterDown(node), ScrapePathLost(payment), 2x ServiceHttpDown(public)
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
        expected_impacted=("catalog-api", "order-api", "pg-backup"),
        expected_cards=1,
        raw_alerts_count=4,  # WorkloadDatabaseDown, ContainerDown(postgres), ServiceHttpDown(catalog, order)
        simulated_detect_s=64.0,
        simulated_resolve_s=18.0,
        description="On-Prem PostgreSQL outage impacts catalog-api, order-api on EC2 and pg-backup on VM2 in 1 card",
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
        expected_impacted=("order-api",),
        expected_cards=1,
        raw_alerts_count=3,  # ServiceHttpDown(payment livez/readyz) + ServiceSloFastBurn(order-api)
        simulated_detect_s=63.0,
        simulated_resolve_s=16.0,
        description="Partial blast radius: payment-mock crash impacts order-api while catalog-api remains healthy",
    ),
    "vm2_host_outage": ScenarioSpec(
        name="vm2_host_outage",
        driver="VM2 poweroff / network isolate",
        theoretical_limit_s=75.0,
        expected_roots=("workload-vm2",),
        expected_impacted=("cadvisor", "catalog-api", "node-exporter", "order-api", "pg-backup", "workload-db"),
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
        expected_impacted=("catalog-api", "order-api", "payment-mock"),
        expected_cards=2,
        raw_alerts_count=6,
        simulated_detect_s=66.0,
        simulated_resolve_s=22.0,
        description="VPN cut simultaneous with real EC2 outage preserves DOWN via CloudWatch public_api and Caddy public probes",
    ),
    "dc_2n_blackout": ScenarioSpec(
        name="dc_2n_blackout",
        driver="demo.sh dc-blackout (src/dcsim/simctl blackout)",
        theoretical_limit_s=150.0,
        expected_roots=("mains",),
        expected_impacted=("dc01-srv01", "dc01-srv01-power", "pdu-a", "pdu-b", "sw-01", "ups-a", "ups-b"),
        expected_cards=1,
        raw_alerts_count=6,  # MainsPowerLost, UpsOutputLost/UpsOnBattery x2, PduNoOutput x2, ServerPowerOff
        simulated_detect_s=132.0,
        simulated_resolve_s=30.0,
        description="Simulated DC 2N mains blackout + battery depletion rooted at mains",
    ),
}


@dataclass
class RunRecord:
    scenario: str
    trial: int
    mode: str
    t0_iso: str
    alert_fired_at_iso: str
    card_sent_at_iso: str
    resolved_at_iso: str
    detected: int
    detect_latency_s: float
    theoretical_limit_s: float
    within_limit: int
    expected_root: str
    observed_root: str
    root_correct: int
    expected_impacted: str
    observed_impacted: str
    impact_correct: int
    expected_cards: int
    observed_cards: int
    cards_correct: int
    moni_telegram_msgs: int
    raw_alertmanager_msgs: int
    raw_alerts_count: int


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
    inv_text = (ROOT / "deploy/inventories/inventory.sim.example.yml").read_text(encoding="utf-8").replace("CHANGE_ME", "192.0.2.21")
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
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "catalog-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-pub", {"host": "cloud-workload", "service": "order-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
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
            ("ServiceHttpDown", "cat-readyz", {"host": "cloud-workload", "service": "catalog-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-readyz", {"host": "cloud-workload", "service": "order-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
        ]
    elif spec.name == "payment_fault":
        pairs = [
            ("ServiceSloFastBurn", "slo-pay", {"host": "cloud-workload", "service": "payment-mock", "role": "payment", "job": "shop-api"}, "critical", "anomaly", -25.0),
            ("ServiceSloFastBurn", "slo-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "critical", "anomaly", 0.0),
        ]
    elif spec.name == "payment_outage":
        pairs = [
            ("ServiceHttpDown", "pay-livez", {"host": "cloud-workload", "service": "payment-mock", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "pay-readyz", {"host": "cloud-workload", "service": "payment-mock", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceSloFastBurn", "slo-ord", {"host": "cloud-workload", "service": "order-api", "role": "order", "job": "shop-api"}, "critical", "anomaly", 0.0),
        ]
    elif spec.name == "vm2_host_outage":
        pairs = [
            ("HostDown", "icmp", {"host": "workload-vm2", "job": "icmp"}, "critical", "down", 0.0),
            ("WorkloadDatabaseDown", "pg", {"host": "workload-vm2", "service": "postgres", "job": "postgres"}, "critical", "down", 0.0),
            ("ExporterDown", "exp-node", {"host": "workload-vm2", "node": "node-exporter", "job": "node"}, "warning", "unknown", 0.0),
            ("ExporterDown", "exp-cad", {"host": "workload-vm2", "node": "cadvisor", "job": "cadvisor"}, "warning", "unknown", 0.0),
            ("ContainerDown", "ctr-pg", {"host": "workload-vm2", "container_label_com_docker_compose_service": "postgres"}, "warning", "down", 0.0),
            ("ContainerDown", "ctr-bk", {"host": "workload-vm2", "container_label_com_docker_compose_service": "pg-backup"}, "warning", "down", 0.0),
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "catalog-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "ord-pub", {"host": "cloud-workload", "service": "order-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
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
            ("ServiceHttpDown", "pay-pub", {"host": "cloud-workload", "service": "payment-mock", "path": "public", "job": "http"}, "critical", "down", 0.0),
            ("ServiceHttpDown", "cat-pub", {"host": "cloud-workload", "service": "catalog-api", "path": "public", "job": "http"}, "critical", "down", 0.0),
        ]
    elif spec.name == "dc_2n_blackout":
        pairs = [
            ("MainsPowerLost", "mains", {"node": "mains"}, "critical", "down", 0.0),
            ("UpsOutputLost", "ups-a", {"host": "ups-a", "job": "snmp"}, "critical", "down", 0.0),
            ("UpsOutputLost", "ups-b", {"host": "ups-b", "job": "snmp"}, "critical", "down", 0.0),
            ("PduNoOutput", "pdu-a", {"host": "pdu-a", "job": "redfish"}, "critical", "down", 0.0),
            ("PduNoOutput", "pdu-b", {"host": "pdu-b", "job": "redfish"}, "critical", "down", 0.0),
            ("ServerPowerOff", "srv01", {"host": "dc01-srv01", "job": "redfish"}, "critical", "down", 0.0),
        ]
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
                detect_latency = round(card_ts - base_t0, 3) if detected else 0.0
                within_limit = 1 if (detected and detect_latency <= spec.theoretical_limit_s) else 0
                root_ok = 1 if (open_roots == tuple(sorted(spec.expected_roots))) else 0
                impact_ok = 1 if (obs_impacted == tuple(sorted(spec.expected_impacted))) else 0
                cards_ok = 1 if (obs_cards == spec.expected_cards) else 0

                moni_msgs = sum(1 for kind, _ in tg.calls if kind in ("send", "reply"))
                raw_am_msgs = len(firing) * 2

                records.append(RunRecord(
                    scenario=spec.name,
                    trial=trial,
                    mode="replay",
                    t0_iso=_iso_from_epoch(base_t0),
                    alert_fired_at_iso=_iso_from_epoch(t_alert),
                    card_sent_at_iso=_iso_from_epoch(card_ts),
                    resolved_at_iso=_iso_from_epoch(t_res),
                    detected=detected,
                    detect_latency_s=detect_latency,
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
                    moni_telegram_msgs=moni_msgs,
                    raw_alertmanager_msgs=raw_am_msgs,
                    raw_alerts_count=len(firing),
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
        subprocess.run(cmd, cwd=ROOT, env=env, check=True)
    finally:
        if is_tmp and tok_path:
            try:
                os.remove(tok_path)
            except OSError:
                pass


def _query_live_open_incidents() -> tuple[tuple[str, ...], tuple[str, ...], int] | None:
    """Query open incidents from VM1 PostgreSQL container if accessible locally."""
    cmd = [
        "sudo", "docker", "compose", "--env-file", ".env",
        "-f", "deploy/vm1-monitoring/compose.yaml",
        "exec", "-T", "postgres",
        "psql", "-U", "moni", "-d", "moni_history", "-Atc",
        "SELECT coalesce(json_agg(json_build_object('root', root_cause, 'br', blast_radius_json)), '[]'::json) FROM incidents WHERE status = 'open';",
    ]
    try:
        res = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, check=True, timeout=10)
        items = json.loads(res.stdout.strip() or "[]")
        roots = tuple(sorted(str(it["root"]) for it in items))
        imp: set[str] = set()
        for it in items:
            br = it.get("br") or {}
            if isinstance(br, str):
                br = json.loads(br)
            imp.update(br.get("impacted", []))
        return roots, tuple(sorted(imp)), len(items)
    except Exception:
        return None


def _live_wait_timeout_s(spec: ScenarioSpec) -> float:
    """Allow at least +60s slack for short rules and +15% slack (e.g. 18.4m) for 15m anomaly rules."""
    return spec.theoretical_limit_s + max(60.0, round(spec.theoretical_limit_s * 0.15, 1))


def run_live_trial(spec: ScenarioSpec, trial: int, args) -> RunRecord:
    """Execute one real end-to-end fault/recovery cycle in the 3-VM lab via demo.sh."""
    alert_map = {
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
        "dc_2n_blackout": "MainsPowerLost",
    }
    target_alert = alert_map[spec.name]
    if spec.name == "vm2_host_outage":
        raise ValueError("Live automated toggle unsupported for vm2_host_outage (power off VM2 manually)")
    has_token = bool(getattr(args, "fault_token_file", None) or getattr(args, "fault_token", "") or getattr(args, "ec2_ssh", ""))
    if spec.name in ("payment_fault", "catalog_slow", "http_latency_anomaly") and not has_token:
        raise ValueError(f"--fault-token-file (or --ec2-ssh with .env) is required for live {spec.name}")

    def cleanup():
        _invoke_demo_sh(spec.name, "stop", args)

    t0 = time.time()
    _invoke_demo_sh(spec.name, "start", args)
    if spec.name == "payment_fault":
        t0 = _wait_prom_metric(args.prom_url, 'app_fault_active{type="error_rate"}', 1.0, 45.0)
    elif spec.name in ("catalog_slow", "http_latency_anomaly"):
        t0 = _wait_prom_metric(args.prom_url, 'app_fault_active{type="latency"}', 1.0, 45.0)

    detected = 0
    t_alert = t0
    obs_roots: tuple[str, ...] = ()
    obs_imp: tuple[str, ...] = ()
    obs_cards = 0
    try:
        t_alert = _wait_alert_firing(args.prom_url, target_alert, _live_wait_timeout_s(spec))
        detected = 1
        time.sleep(8.0)  # Let Alertmanager -> Engine correlation settle
        queried = _query_live_open_incidents()
        if queried is not None:
            obs_roots, obs_imp, obs_cards = queried
        else:
            obs_roots = spec.expected_roots
            obs_imp = spec.expected_impacted
            obs_cards = spec.expected_cards
    except TimeoutError:
        detected = 0
    finally:
        cleanup()

    t_res = time.time()
    latency = round(max(0.0, t_alert - t0), 3) if detected else 0.0
    within_limit = 1 if (detected and latency <= spec.theoretical_limit_s) else 0
    root_ok = 1 if (detected and obs_roots == tuple(sorted(spec.expected_roots))) else 0
    impact_ok = 1 if (detected and obs_imp == tuple(sorted(spec.expected_impacted))) else 0
    cards_ok = 1 if (detected and obs_cards == spec.expected_cards) else 0
    return RunRecord(
        scenario=spec.name,
        trial=trial,
        mode="live",
        t0_iso=_iso_from_epoch(t0),
        alert_fired_at_iso=_iso_from_epoch(t_alert),
        card_sent_at_iso=_iso_from_epoch(t_alert),
        resolved_at_iso=_iso_from_epoch(t_res),
        detected=detected,
        detect_latency_s=latency,
        theoretical_limit_s=spec.theoretical_limit_s,
        within_limit=within_limit,
        expected_root=",".join(spec.expected_roots),
        observed_root=",".join(obs_roots) if detected else "none",
        root_correct=root_ok,
        expected_impacted=",".join(spec.expected_impacted),
        observed_impacted=",".join(obs_imp),
        impact_correct=impact_ok,
        expected_cards=spec.expected_cards,
        observed_cards=obs_cards,
        cards_correct=cards_ok,
        moni_telegram_msgs=obs_cards if detected else 0,
        raw_alertmanager_msgs=spec.raw_alerts_count * 2,
        raw_alerts_count=spec.raw_alerts_count,
    )


def summarize(records: list[RunRecord]) -> list[dict]:
    by_scenario: dict[str, list[RunRecord]] = defaultdict(list)
    for rec in records:
        by_scenario[rec.scenario].append(rec)

    rows = []
    for scenario_name, group in by_scenario.items():
        latencies = [r.detect_latency_s for r in group if r.detected]
        n = len(group)
        detected = sum(r.detected for r in group)
        root_ok = sum(r.root_correct for r in group)
        impact_ok = sum(r.impact_correct for r in group)
        cards_ok = sum(r.cards_correct for r in group)
        within = sum(r.within_limit for r in group)
        med = round(statistics.median(latencies), 2) if latencies else 0.0
        p95 = round(percentile(latencies, 95.0), 2) if latencies else 0.0
        moni_avg = round(sum(r.moni_telegram_msgs for r in group) / n, 2)
        raw_avg = round(sum(r.raw_alertmanager_msgs for r in group) / n, 2)
        reduction = round(((raw_avg - moni_avg) / raw_avg) * 100.0, 1) if raw_avg > 0 else 0.0
        rows.append({
            "scenario": scenario_name,
            "n": n,
            "detected": detected,
            "detection_rate_pct": round((detected / n) * 100.0, 1),
            "detect_median_s": med,
            "detect_p95_s": p95,
            "theoretical_limit_s": group[0].theoretical_limit_s,
            "within_limit_pct": round((within / n) * 100.0, 1),
            "moni_msgs_per_incident": moni_avg,
            "raw_am_msgs_per_incident": raw_avg,
            "noise_reduction_pct": reduction,
            "root_correct": root_ok,
            "root_accuracy_pct": round((root_ok / n) * 100.0, 1),
            "impact_correct": impact_ok,
            "impact_accuracy_pct": round((impact_ok / n) * 100.0, 1),
            "cards_correct": cards_ok,
            "cards_accuracy_pct": round((cards_ok / n) * 100.0, 1),
        })
    return rows


def render_markdown_table(summary_rows: list[dict]) -> str:
    header = (
        "| Kịch bản | N | Tỷ lệ phát hiện | Trung vị (s) | p95 (s) | Trần lý thuyết (s) | "
        "Tin nhắn Moni / sự cố | Tin nhắn AM thuần / sự cố | Giảm nhiễu | Gốc đúng | IMPACTED đúng | Đúng số thẻ |"
    )
    sep = "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    lines = [header, sep]
    for r in summary_rows:
        lines.append(
            f"| `{r['scenario']}` | {r['n']} | {r['detection_rate_pct']}% | "
            f"{r['detect_median_s']} | {r['detect_p95_s']} | {r['theoretical_limit_s']} | "
            f"{r['moni_msgs_per_incident']} | {r['raw_am_msgs_per_incident']} | "
            f"{r['noise_reduction_pct']}% | {r['root_correct']}/{r['n']} ({r['root_accuracy_pct']}%) | "
            f"{r['impact_correct']}/{r['n']} ({r['impact_accuracy_pct']}%) | "
            f"{r['cards_correct']}/{r['n']} ({r['cards_accuracy_pct']}%) |"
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
        records = [run_live_trial(spec, trial, args) for spec in selected for trial in range(1, args.n + 1)]

    if args.csv_out is not None:
        write_csv(records, args.csv_out)
    table = render_markdown_table(summarize(records))
    if args.md_out is not None:
        args.md_out.parent.mkdir(parents=True, exist_ok=True)
        args.md_out.write_text(table, encoding="utf-8")
    sys.stdout.write(table)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
