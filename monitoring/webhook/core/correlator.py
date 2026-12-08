"""Blast radius and root-cause attribution (spec v12, sections 5.2 and 5.3).

``evaluate(dag, obs)`` walks the DAG in topological order and, for every
node v, computes:

* Step A: inf(v), inferred from what its operational parents pass down;
* Step B: C(v), merging the direct observation obs(v) with inf(v);
* Step C: what v passes down to its children.

``attribute(dag, obs)`` finds the root set R and assigns every
(node, label) pair to the roots it depends on, using the but-for test:
for each r in R, re-run evaluate with obs(r) := UP, the other roots kept as
observed and every non-root set to NONE.

Observations are plain values: ``UP``, ``DOWN``, ``UNKNOWN``, ``NONE`` or
``Buffering(ttl)`` with ttl in seconds (``None`` when it is unknown, shown
as ``TTL = ?``). A node missing from ``obs`` is ``NONE``.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from core.dag import Dag

UP = "UP"
DOWN = "DOWN"
UNKNOWN = "UNKNOWN"
NONE = "NONE"

HEALTHY = "HEALTHY"
IMPACTED = "IMPACTED"
DEGRADED = "DEGRADED"
AT_RISK = "AT_RISK"

# Problem labels, in the order they are reported.
LEVELS = (IMPACTED, DEGRADED, AT_RISK, UNKNOWN)


@dataclass(frozen=True)
class Buffering:
    """Still serving on a finite reserve, such as a UPS on battery."""

    ttl: float | None = None


@dataclass(frozen=True)
class Verdict:
    """C(v): the final labels of a node plus its flags."""

    labels: frozenset
    ttl: float | None = None
    topology_mismatch: bool = False
    redundancy_unverified: bool = False

    @property
    def problems(self) -> frozenset:
        return self.labels - {HEALTHY}

    def passdown(self):
        """Step C: the state an operational child sees from this parent."""
        if IMPACTED in self.labels:
            return DOWN
        if UNKNOWN in self.labels:
            return UNKNOWN
        if AT_RISK in self.labels:
            return Buffering(self.ttl)
        return HEALTHY


_HEALTHY = Verdict(frozenset({HEALTHY}))


def _add_ttl(ttl, delay):
    return None if ttl is None else ttl + delay


def _min_ttl(a, b):
    if a is None or b is None:
        return None
    return min(a, b)


def _sort_key(ttl):
    return (ttl is None, ttl if ttl is not None else 0.0)


def infer(n: int, q: int, passed: list) -> Verdict:
    """Step A: inf(v) from the n states passed down by operational parents."""
    if n == 0:
        return _HEALTHY
    d = sum(1 for state in passed if state == DOWN)
    u = sum(1 for state in passed if state == UNKNOWN)
    buffering = sorted((s.ttl for s in passed if isinstance(s, Buffering)), key=_sort_key)
    h_now = n - d - u

    if h_now + u < q:
        return Verdict(frozenset({IMPACTED}))
    if h_now < q:
        return Verdict(frozenset({UNKNOWN}))

    labels: set[str] = set()
    ttl = None
    if h_now < n and d >= 1:
        labels.add(DEGRADED)
    j = h_now - q + 1
    if j <= len(buffering):
        labels.add(AT_RISK)
        ttl = buffering[j - 1]
    unverified = d == 0 and u > 0
    if not labels:
        return Verdict(frozenset({HEALTHY}), redundancy_unverified=unverified)
    return Verdict(frozenset(labels), ttl=ttl, redundancy_unverified=unverified)


def merge(observed, inferred: Verdict) -> Verdict:
    """Step B: combine obs(v) with inf(v) into C(v) (the 9-row table)."""
    if observed == DOWN:
        return Verdict(frozenset({IMPACTED}))
    if isinstance(observed, Buffering):
        ttl = observed.ttl
        if AT_RISK in inferred.labels:
            ttl = _min_ttl(ttl, inferred.ttl)
        labels = {AT_RISK}
        if DEGRADED in inferred.labels:
            labels.add(DEGRADED)
        return Verdict(frozenset(labels), ttl=ttl)
    if observed == UP:
        if IMPACTED in inferred.labels:
            return Verdict(frozenset({HEALTHY}), topology_mismatch=True)
        if UNKNOWN in inferred.labels:
            return _HEALTHY
        return inferred
    if observed == UNKNOWN:
        if IMPACTED in inferred.labels:
            return Verdict(frozenset({IMPACTED}))
        kept = inferred.labels & {DEGRADED, AT_RISK}
        return Verdict(
            frozenset({UNKNOWN} | kept),
            ttl=inferred.ttl if AT_RISK in kept else None,
        )
    if observed == NONE:
        return inferred
    raise ValueError(f"unknown observation {observed!r}")


def _walk(dag: Dag, obs: dict) -> tuple[dict[str, Verdict], dict[str, Verdict]]:
    """Return (C, inf) for every node, in one pass over the topological order."""
    verdicts: dict[str, Verdict] = {}
    inferred: dict[str, Verdict] = {}
    for nid in dag.order:
        edges = dag.parents(nid)
        passed = []
        for edge in edges:
            state = verdicts[edge.parent].passdown()
            if isinstance(state, Buffering):
                state = Buffering(_add_ttl(state.ttl, edge.propagation_delay))
            passed.append(state)
        inferred[nid] = infer(len(edges), dag.nodes[nid].quorum(len(edges)), passed)
        verdicts[nid] = merge(obs.get(nid, NONE), inferred[nid])
    return verdicts, inferred


def evaluate(dag: Dag, obs: dict) -> dict[str, Verdict]:
    """C(v) for every node of the DAG."""
    return _walk(dag, obs)[0]


def find_roots(dag: Dag, obs: dict) -> list[str]:
    """R: nodes observed abnormal while every operational parent is healthy."""
    _, inferred = _walk(dag, obs)
    return [
        nid for nid in dag.order
        if obs.get(nid, NONE) not in (UP, NONE) and inferred[nid].labels == frozenset({HEALTHY})
    ]


@dataclass
class Attribution:
    roots: list[str]
    verdicts: dict[str, Verdict]
    impact: dict[str, set] = field(default_factory=dict)  # root -> {(node, label)}
    overdetermined: set = field(default_factory=set)  # {(node, label)}

    def incident(self, root: str) -> dict:
        """One incident in the shape of the scenario ``expected`` block."""
        pairs = self.impact.get(root, set())
        out = {"root_cause": root}
        for level in LEVELS:
            out[level.lower()] = sorted(n for n, label in pairs if label == level)
        return out

    def incidents(self) -> list[dict]:
        return [self.incident(r) for r in self.roots]

    def triples(self) -> set:
        """{(root, node, label)} as used by the Blast Radius F1 metric."""
        return {(r, n, label) for r, pairs in self.impact.items() for n, label in pairs}


def attribute(dag: Dag, obs: dict) -> Attribution:
    """Assign each (v, c) with c a problem label of C(v) to the roots behind it.

    Cost: one evaluate per root, O(|R| * (|V| + |E|)).
    """
    verdicts, inferred = _walk(dag, obs)
    roots = [
        nid for nid in dag.order
        if obs.get(nid, NONE) not in (UP, NONE) and inferred[nid].labels == frozenset({HEALTHY})
    ]
    root_set = set(roots)
    impact: dict[str, set] = {r: set() for r in roots}

    for r in roots:
        counterfactual = {nid: NONE for nid in dag.nodes}
        for other in roots:
            counterfactual[other] = obs.get(other, NONE)
        counterfactual[r] = UP
        what_if = evaluate(dag, counterfactual)
        for nid, verdict in verdicts.items():
            if nid == r:
                continue
            for label in verdict.problems:
                if label not in what_if[nid].labels:
                    impact[r].add((nid, label))

    # Overdetermination: a pair no single repair removes (an ALL gate with two
    # parents down on their own) goes to every root that is an ancestor of it.
    covered = {pair for pairs in impact.values() for pair in pairs}
    overdetermined = set()
    for nid, verdict in verdicts.items():
        if nid in root_set:
            continue
        ancestors = dag.ancestors(nid)
        for label in verdict.problems:
            if (nid, label) in covered:
                continue
            for r in roots:
                if r in ancestors:
                    impact[r].add((nid, label))
                    overdetermined.add((nid, label))

    return Attribution(roots=roots, verdicts=verdicts, impact=impact, overdetermined=overdetermined)


def format_ttl(ttl: float | None) -> str:
    """Human text for a card: ``TTL = 12m30s`` or ``TTL = ?``."""
    if ttl is None:
        return "TTL = ?"
    seconds = int(round(ttl))
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"TTL = {hours}h{minutes:02d}m"
    if minutes:
        return f"TTL = {minutes}m{seconds:02d}s"
    return f"TTL = {seconds}s"
