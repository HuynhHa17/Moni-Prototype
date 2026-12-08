"""Dependency DAG for the Correlation & Blast Radius Engine (spec v12, section 5.1).

Pure standard library. A DAG holds:

* nodes, each with an operational gate (ALL, ANY or K_OF_N with k) over its
  operational parents;
* operational edges parent -> child, each with a ``propagation_delay`` in
  seconds, which decide whether the child can run;
* observation edges (for example ``vpn-tunnel -> cloud-workload``), which only
  decide whether a measurement channel of the child is usable. They never
  count toward the gate's n(v) or q(v).

``load_topology`` validates a ``topology:`` mapping from inventory.yml,
rejects cycles with Kahn's algorithm and stamps
``dag_version = sha256(canonical_json)[:12]``.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hashlib
import json
import re

GATES = ("ALL", "ANY", "K_OF_N")
_ID_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,62}")


class DagError(ValueError):
    """Raised when a topology is malformed or contains a cycle."""


@dataclass(frozen=True)
class Edge:
    parent: str
    child: str
    propagation_delay: float = 0.0


@dataclass(frozen=True)
class Node:
    id: str
    kind: str = ""
    gate: str = "ALL"
    k: int | None = None
    ttl_query: str = ""
    source: str = ""
    aliases: tuple[str, ...] = ()   # other names alerts use for this node (e.g. a Compose service)
    simulated: bool = False         # CLN-06: fed by dc-sim, not by real hardware

    def quorum(self, n: int) -> int:
        """q(v): how many of the n operational parents must still serve."""
        if n == 0:
            return 0
        if self.gate == "ALL":
            return n
        if self.gate == "ANY":
            return 1
        return int(self.k or 0)


@dataclass
class Dag:
    nodes: dict[str, Node]
    edges: list[Edge]
    observations: list[tuple[str, str]] = field(default_factory=list)
    order: list[str] = field(default_factory=list)
    version: str = ""

    def __post_init__(self) -> None:
        self._parents: dict[str, list[Edge]] = {nid: [] for nid in self.nodes}
        self._children: dict[str, list[str]] = {nid: [] for nid in self.nodes}
        for edge in self.edges:
            self._parents[edge.child].append(edge)
            self._children[edge.parent].append(edge.child)
        self._observers: dict[str, list[str]] = {nid: [] for nid in self.nodes}
        for source, target in self.observations:
            self._observers[target].append(source)
        self._names: dict[str, str] = {nid: nid for nid in self.nodes}
        for nid, node in self.nodes.items():
            for alias in node.aliases:
                self._names.setdefault(alias, nid)
        if not self.order:
            self.order = topological_order(self.nodes, self.edges, self.observations)
        if not self.version:
            self.version = dag_version(self.canonical())

    def resolve(self, name) -> str | None:
        """Node id for an id or an alias; None when the name is not in the DAG."""
        return self._names.get(name) if isinstance(name, str) else None

    def parents(self, node_id: str) -> list[Edge]:
        """Operational in-edges of a node (observation edges excluded)."""
        return self._parents[node_id]

    def children(self, node_id: str) -> list[str]:
        return self._children[node_id]

    def observed_via(self, node_id: str) -> list[str]:
        """Nodes whose failure blinds a measurement channel of ``node_id``."""
        return self._observers[node_id]

    def ancestors(self, node_id: str) -> set[str]:
        """Operational ancestors of a node."""
        seen: set[str] = set()
        stack = [edge.parent for edge in self._parents[node_id]]
        while stack:
            current = stack.pop()
            if current in seen:
                continue
            seen.add(current)
            stack.extend(edge.parent for edge in self._parents[current])
        return seen

    def canonical(self) -> dict:
        nodes = []
        for nid in sorted(self.nodes):
            node = self.nodes[nid]
            entry: dict = {"id": nid, "kind": node.kind, "gate": node.gate}
            if node.gate == "K_OF_N":
                entry["k"] = node.k
            if node.ttl_query:
                entry["ttl_query"] = node.ttl_query
            if node.source:
                entry["source"] = node.source
            if node.aliases:
                entry["aliases"] = sorted(node.aliases)
            if node.simulated:   # only when set: real topologies keep their dag_version
                entry["simulated"] = True
            entry["depends_on"] = [
                {"id": e.parent, "propagation_delay": _number(e.propagation_delay)}
                for e in sorted(self._parents[nid], key=lambda e: e.parent)
            ]
            entry["observed_via"] = sorted(self._observers[nid])
            nodes.append(entry)
        return {"nodes": nodes}

    def to_json(self) -> dict:
        return {"dag_version": self.version, "order": list(self.order), **self.canonical()}


def _number(value: float):
    return int(value) if float(value).is_integer() else float(value)


def canonical_bytes(canonical: dict) -> bytes:
    return json.dumps(canonical, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def dag_version(canonical: dict) -> str:
    return hashlib.sha256(canonical_bytes(canonical)).hexdigest()[:12]


def topological_order(nodes, edges, observations=()) -> list[str]:
    """Kahn's algorithm over operational and observation edges.

    Ties are broken by node id so the order is deterministic. Raises DagError
    naming the nodes left on a cycle.
    """
    indegree = {nid: 0 for nid in nodes}
    out: dict[str, list[str]] = {nid: [] for nid in nodes}
    pairs = [(e.parent, e.child) for e in edges] + list(observations)
    for parent, child in pairs:
        indegree[child] += 1
        out[parent].append(child)
    ready = sorted(nid for nid, deg in indegree.items() if deg == 0)
    order: list[str] = []
    while ready:
        current = ready.pop(0)
        order.append(current)
        for child in sorted(out[current]):
            indegree[child] -= 1
            if indegree[child] == 0:
                ready.append(child)
        ready.sort()
    if len(order) != len(indegree):
        stuck = sorted(nid for nid, deg in indegree.items() if deg > 0)
        raise DagError(f"topology has a cycle through: {', '.join(stuck)}")
    return order


def _check_id(value, where: str) -> str:
    if not isinstance(value, str) or not _ID_RE.fullmatch(value):
        raise DagError(f"{where}: expected an id (letters, numbers, _, ., -)")
    return value


def _delay(value, where: str) -> float:
    try:
        delay = float(value)
    except (TypeError, ValueError) as exc:
        raise DagError(f"{where}: propagation_delay must be a number of seconds") from exc
    if delay < 0:
        raise DagError(f"{where}: propagation_delay must not be negative")
    return delay


def _as_list(value, where: str) -> list:
    if value in (None, "", {}):
        return []
    if isinstance(value, str):
        return [value]
    if not isinstance(value, list):
        raise DagError(f"{where} must be a list")
    return value


def load_topology(topology: dict) -> Dag:
    """Build a Dag from the ``topology:`` block of inventory.yml.

    Each entry of ``topology.nodes`` has an ``id``, optional ``kind``,
    ``gate`` (ALL by default), ``k`` (K_OF_N only), ``ttl_query``,
    ``source`` (telemetry source for the watermark: prometheus, oob, azure),
    ``aliases`` (other names alerts use for the node, such as the Compose
    service ``nginx`` of the node ``moni-nginx``), ``simulated`` (true for
    nodes fed by dc-sim; cards mark them "(mô phỏng)"),
    ``propagation_delay`` (default for its in-edges), ``depends_on``
    (parent ids, or mappings ``{id, propagation_delay}``) and
    ``observed_via`` (observation parents such as ``vpn-tunnel``).
    """
    if not isinstance(topology, dict):
        raise DagError("topology must be a mapping")
    raw_nodes = topology.get("nodes")
    if not isinstance(raw_nodes, list) or not raw_nodes:
        raise DagError("topology.nodes must be a non-empty list")

    nodes: dict[str, Node] = {}
    pending: list[tuple[str, list, float, list]] = []
    for idx, raw in enumerate(raw_nodes):
        where = f"topology.nodes[{idx}]"
        if not isinstance(raw, dict):
            raise DagError(f"{where} must be a mapping")
        nid = _check_id(raw.get("id"), f"{where}.id")
        if nid in nodes:
            raise DagError(f"{where}: duplicate node id {nid}")
        gate = str(raw.get("gate", "ALL")).upper()
        if gate not in GATES:
            raise DagError(f"{where}.gate must be one of {', '.join(GATES)}")
        k = None
        if gate == "K_OF_N":
            try:
                k = int(raw.get("k"))
            except (TypeError, ValueError) as exc:
                raise DagError(f"{where}.k is required for K_OF_N") from exc
        elif "k" in raw:
            raise DagError(f"{where}.k is only valid with gate K_OF_N")
        simulated = raw.get("simulated", False)
        if isinstance(simulated, str) and simulated.strip().lower() in ("true", "false"):
            simulated = simulated.strip().lower() == "true"   # render_targets' YAML subset gives text
        if not isinstance(simulated, bool):
            raise DagError(f"{where}.simulated must be true or false")
        nodes[nid] = Node(
            id=nid,
            simulated=simulated,
            kind=str(raw.get("kind", "")),
            gate=gate,
            k=k,
            ttl_query=str(raw.get("ttl_query", "")),
            source=str(raw.get("source", "")),
            aliases=tuple(_check_id(a, f"{where}.aliases[{a_idx}]")
                          for a_idx, a in enumerate(_as_list(raw.get("aliases"), f"{where}.aliases"))),
        )
        if nodes[nid].source and not _ID_RE.fullmatch(nodes[nid].source):
            raise DagError(f"{where}.source must be a label such as prometheus, oob or azure")
        default_delay = _delay(raw.get("propagation_delay", 0), f"{where}.propagation_delay")
        pending.append((
            nid,
            _as_list(raw.get("depends_on"), f"{where}.depends_on"),
            default_delay,
            _as_list(raw.get("observed_via"), f"{where}.observed_via"),
        ))

    edges: list[Edge] = []
    observations: list[tuple[str, str]] = []
    for nid, parents, default_delay, observers in pending:
        seen: set[str] = set()
        for p_idx, parent in enumerate(parents):
            where = f"{nid}.depends_on[{p_idx}]"
            delay = default_delay
            if isinstance(parent, dict):
                if "propagation_delay" in parent:
                    delay = _delay(parent["propagation_delay"], where)
                parent = parent.get("id")
            parent = _check_id(parent, where)
            if parent not in nodes:
                raise DagError(f"{where}: unknown node {parent}")
            if parent == nid:
                raise DagError(f"{where}: a node cannot depend on itself")
            if parent in seen:
                raise DagError(f"{where}: duplicate parent {parent}")
            seen.add(parent)
            edges.append(Edge(parent, nid, delay))
        for o_idx, source in enumerate(observers):
            where = f"{nid}.observed_via[{o_idx}]"
            source = _check_id(source, where)
            if source not in nodes:
                raise DagError(f"{where}: unknown node {source}")
            if source == nid or source in seen:
                raise DagError(f"{where}: {source} cannot be both an operational and observation parent")
            observations.append((source, nid))

        node = nodes[nid]
        n = len(seen)
        if n == 0 and node.gate == "K_OF_N":
            raise DagError(f"{nid}: K_OF_N needs operational parents")
        if node.gate == "K_OF_N" and not 1 <= int(node.k) <= n:
            raise DagError(f"{nid}.k must be between 1 and {n}")

    owner: dict[str, str] = {}
    for nid, node in nodes.items():
        for alias in node.aliases:
            if alias in nodes:
                raise DagError(f"{nid}.aliases: {alias} is already a node id")
            if alias in owner:
                raise DagError(f"{nid}.aliases: {alias} is already an alias of {owner[alias]}")
            owner[alias] = nid

    return Dag(nodes=nodes, edges=edges, observations=observations)


def load_json(data: dict) -> Dag:
    """Rebuild a Dag from the output of ``Dag.to_json`` and check its version."""
    dag = load_topology({"nodes": data.get("nodes", [])})
    stamped = data.get("dag_version")
    if stamped and stamped != dag.version:
        raise DagError(f"dag_version mismatch: file says {stamped}, content hashes to {dag.version}")
    return dag
