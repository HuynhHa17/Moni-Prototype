"""L32 · E1: evidence from raw metrics for "blind" alerts.

Pure standard library, no I/O: the Engine takes a snapshot of raw series (taken by
``storage.prom_evidence``), stores it in the database, and this module decides from the
stored snapshot. So the correlator stays a pure function of what is in the database and
an offline replay gives the same answer.

A blind alert only says "VM1 cannot see it": HostDown over ICMP, ExporterDown,
TargetMissing, ProbeScrapeFailed. Before L32 the Engine read such an alert as "the node
is DOWN". On 13/12 that put the first card of every VPN cut on the wrong root
(cloud-workload), and an Alertmanager inhibit rule built on the same alert hides real
failures (W2). Here a node whose firing alerts are all blind is judged by the snapshot:

* CHANNEL_DOWN: an observation channel of the node (``observed_via``, e.g. vpn-tunnel)
  is dead on every one of its own series. The channel is the root, the node is UNKNOWN.
* ALIVE: some series of the node or of a node below it (a running child needs a running
  parent) answered on every sample. The node is not down; its blind alerts are a
  "lost observation" anomaly, and they must not hide a child that is really down.
* ALL_DEAD: every usable series of the node itself is dead on every sample, nothing below
  it is alive. The node is DOWN even though only blind alerts fired.
* UNDECIDED: no snapshot, stale snapshot, flapping series: behave as before L32.

Each series in a snapshot is ``{"metric": "up"|"probe_success", "labels": {...},
"min": x, "max": y}`` with min/max over the last 30 s (two scrapes at 15 s), so
"stable" means both samples agree. A series whose path is not out-of-band (public,
public_api) and whose node is observed through a channel that is dead is no evidence
either way. ``up`` of a blackbox probe job only says the probe was scraped, never that
the target answered, so it is ignored.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json

from core.dag import Dag

BLIND_ALERTS = frozenset({"HostDown", "ExporterDown", "TargetMissing", "ProbeScrapeFailed"})
OUT_OF_BAND_PATHS = frozenset({"public", "public_api"})
# L62: VM1's own way out to the Internet. Out-of-band paths bypass the tunnel, not this:
# when it is dead, the public HTTPS probe and the tunnel are blind too.
UPLINK_KIND = "uplink"


def is_uplink(dag: Dag, node: str) -> bool:
    return node in dag.nodes and dag.nodes[node].kind == UPLINK_KIND
MAX_AGE_S = 45.0

CHANNEL_DOWN = "channel_down"
ALIVE = "alive"
ALL_DEAD = "all_dead"
UNDECIDED = "undecided"


def is_blind(labels: dict) -> bool:
    return str(labels.get("alertname", "")) in BLIND_ALERTS


@dataclass(frozen=True)
class Snapshot:
    taken_at: float
    series: list = field(default_factory=list)

    def to_json(self) -> dict:
        return {"taken_at": self.taken_at, "series": self.series}

    @classmethod
    def from_json(cls, data: dict) -> "Snapshot":
        return cls(taken_at=float(data["taken_at"]), series=list(data.get("series") or []))

    def dumps(self) -> str:
        return json.dumps(self.to_json(), sort_keys=True, ensure_ascii=False)


def fresh(snapshot: Snapshot | None, now: float) -> bool:
    return snapshot is not None and 0.0 <= now - snapshot.taken_at <= MAX_AGE_S


@dataclass(frozen=True)
class Verdict:
    kind: str
    observer: str | None = None
    note: str = ""


def _probe_jobs(series: list) -> set:
    return {s["labels"].get("job") for s in series if s.get("metric") == "probe_success"}


def _describe(item: dict) -> str:
    labels = item["labels"]
    what = labels.get("service") or labels.get("node") or labels.get("host") or "?"
    return f"{item['metric']}{{job={labels.get('job', '?')}, {what}}}"


def _usable(series: list, node_of) -> list[tuple[str, dict]]:
    probe_jobs = _probe_jobs(series)
    out = []
    for item in series:
        if item.get("metric") == "up" and item["labels"].get("job") in probe_jobs:
            continue
        node = node_of(item["labels"])
        if node is not None:
            out.append((node, item))
    return out


def _dead(item: dict) -> bool:
    return float(item["max"]) <= 0.0


def _alive(item: dict) -> bool:
    return float(item["min"]) >= 1.0


def dead_channels(dag: Dag, node_of, snapshot: Snapshot) -> set:
    """Observation channels whose own series are all dead on every sample."""
    channels = {src for src, _ in dag.observations}
    own: dict[str, list] = {}
    for node, item in _usable(snapshot.series, node_of):
        if node in channels:
            own.setdefault(node, []).append(item)
    return {c for c, items in own.items() if items and all(_dead(i) for i in items)}


def _watchers(dag: Dag, node: str) -> set:
    """Every channel ``node`` is seen through: its own, its ancestors', and the channels
    those channels are seen through (L62: EC2 -> vpn-tunnel -> vm1-uplink)."""
    todo = [node] + sorted(dag.ancestors(node))
    seen: set = set()
    while todo:
        cur = todo.pop()
        for ch in dag.observed_via(cur):
            if ch not in seen:
                seen.add(ch)
                todo.append(ch)
    return seen


def _blinded(dag: Dag, node: str, item: dict, dead: set) -> bool:
    watchers = _watchers(dag, node)
    if str(item["labels"].get("path", "")).lower() in OUT_OF_BAND_PATHS:
        watchers = {w for w in watchers if is_uplink(dag, w)}
    return bool(watchers & dead)


def decide(dag: Dag, node_of, node: str, snapshot: Snapshot | None) -> Verdict:
    if snapshot is None:
        return Verdict(UNDECIDED)
    usable = _usable(snapshot.series, node_of)
    dead = dead_channels(dag, node_of, snapshot)

    gone = sorted(c for c in dag.observed_via(node) if c in dead)
    if gone:
        channel = gone[0]
        # L62: a dead channel that is itself seen through a dead channel is blind, not the
        # cause (the tunnel is dark because VM1 has no way out at all).
        while True:
            above = sorted(c for c in dag.observed_via(channel) if c in dead)
            if not above:
                break
            channel = above[0]
        proof = [_describe(i) for n, i in usable if n == channel]
        return Verdict(CHANNEL_DOWN, channel,
                       f"kênh quan sát {channel} chết trên số liệu thô ({', '.join(proof)} = 0 trong 30 s)")

    below = {n for n in dag.nodes if node in dag.ancestors(n)}  # operational descendants
    own = [i for n, i in usable if n == node and not _blinded(dag, n, i, dead)]
    under = [i for n, i in usable if n in below and not _blinded(dag, n, i, dead)]

    alive = [i for i in own + under if _alive(i)]
    if alive:
        return Verdict(ALIVE, None,
                       f"{node} vẫn sống: {', '.join(_describe(i) for i in alive[:3])} = 1 trong 30 s")
    if own and all(_dead(i) for i in own) and all(_dead(i) for i in under):
        return Verdict(ALL_DEAD, None,
                       f"mọi đường tới {node} đều chết trong 30 s ({', '.join(_describe(i) for i in own[:3])})")
    return Verdict(UNDECIDED)
