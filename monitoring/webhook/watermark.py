"""Per-incident event-time watermark (spec v12, section 3.2).

Each telemetry source s has a maximum lag L_s. Its watermark is

    W_s(t) = (latest event time received from s) - L_s

or ``t - L_s`` while s is quiet but alive (Watchdog flowing and up == 1).
Azure Monitor is the exception: an alive Azure source advances only with the
timestamp of the newest data point the API returned.

An incident I that started at t0(I) only waits for the sources of its own
branch S(I):

    W(I, t) = min over s in S(I) of W_s(t)

* W(I, t) >= t0                      -> the root cause is locked;
* W(I, t) >= t0 + D (max propagation) -> the impact list is locked;
* still short after T_max = 2 * max L_s over S(I) (10 minutes at most)
  -> lock anyway with ``stabilized_by_timeout = True``.

A DOWN source (up == 0) stops advancing, which is what makes the timeout
necessary.
"""

from __future__ import annotations

from dataclasses import dataclass, field

PROMETHEUS = "prometheus"
OOB = "oob"          # SNMP / Redfish
AZURE = "azure"      # Azure Monitor API

DEFAULT_LAGS = {PROMETHEUS: 30.0, OOB: 90.0, AZURE: 300.0}
MAX_TIMEOUT = 600.0

_KIND_SOURCES = {
    "ups": OOB, "pdu": OOB, "bmc": OOB, "server": OOB,
    "cloud-vm": AZURE, "cloud": AZURE,
}


def source_of(node) -> str:
    """Telemetry source of a DAG node: its ``source`` field, else by ``kind``."""
    if getattr(node, "source", ""):
        return node.source
    return _KIND_SOURCES.get(getattr(node, "kind", ""), PROMETHEUS)


def branch_sources(dag, root: str) -> set[str]:
    """S(I): sources of the root, its operational ancestors and its descendants."""
    members = {root} | dag.ancestors(root) | descendants(dag, root)
    return {source_of(dag.nodes[nid]) for nid in members}


def descendants(dag, root: str) -> set[str]:
    seen: set[str] = set()
    stack = list(dag.children(root))
    while stack:
        current = stack.pop()
        if current in seen:
            continue
        seen.add(current)
        stack.extend(dag.children(current))
    return seen


def max_propagation(dag, root: str) -> float:
    """D: the longest sum of propagation_delay on any path down from the root."""
    best: dict[str, float] = {root: 0.0}
    for nid in dag.order:
        if nid not in best:
            continue
        for child in dag.children(nid):
            delay = next(e.propagation_delay for e in dag.parents(child) if e.parent == nid)
            best[child] = max(best.get(child, 0.0), best[nid] + delay)
    return max(best.values())


@dataclass
class SourceState:
    lag: float
    latest_event: float | None = None
    alive: bool = False
    data_time: float | None = None  # Azure: newest data point returned by the API


class Watermarks:
    """Tracks W_s for every source; all times are epoch seconds."""

    def __init__(self, lags: dict[str, float] | None = None):
        self.sources: dict[str, SourceState] = {
            name: SourceState(lag=float(lag)) for name, lag in (lags or DEFAULT_LAGS).items()
        }

    def _state(self, source: str) -> SourceState:
        if source not in self.sources:
            raise KeyError(f"unknown telemetry source {source!r}; known: {sorted(self.sources)}")
        return self.sources[source]

    def lag(self, source: str) -> float:
        return self._state(source).lag

    def observe(self, source: str, event_time: float) -> None:
        """An alert or data point stamped ``event_time`` arrived from ``source``."""
        state = self._state(source)
        if state.latest_event is None or event_time > state.latest_event:
            state.latest_event = event_time

    def set_alive(self, source: str, alive: bool, data_time: float | None = None) -> None:
        """Liveness from Watchdog + up == 1. Azure also reports its newest data time."""
        state = self._state(source)
        state.alive = alive
        if data_time is not None and (state.data_time is None or data_time > state.data_time):
            state.data_time = data_time

    def source_mark(self, source: str, now: float) -> float | None:
        """W_s(now), or None when nothing is known about the source yet."""
        state = self._state(source)
        candidates = []
        if state.latest_event is not None:
            candidates.append(state.latest_event)
        if state.alive:
            if source == AZURE:
                if state.data_time is not None:
                    candidates.append(state.data_time)
            else:
                candidates.append(now)
        if not candidates:
            return None
        return max(candidates) - state.lag

    def mark(self, sources, now: float) -> float | None:
        """W(I, now) = min over S(I). None if any source has never reported."""
        marks = [self.source_mark(s, now) for s in sources]
        if not marks or any(m is None for m in marks):
            return None
        return min(marks)


@dataclass
class Lock:
    """Result of checking one incident against the watermark."""

    root_locked: bool = False
    impact_locked: bool = False
    stabilized_by_timeout: bool = False
    watermark: float | None = None


@dataclass
class IncidentClock:
    """The watermark bookkeeping of one incident I."""

    t0: float
    sources: set[str]
    max_delay: float = 0.0
    root_locked_at: float | None = None
    impact_locked_at: float | None = None
    stabilized_by_timeout: bool = False
    _timeout: float = field(default=MAX_TIMEOUT, repr=False)

    @classmethod
    def for_root(cls, dag, root: str, t0: float, watermarks: Watermarks) -> "IncidentClock":
        sources = branch_sources(dag, root)
        timeout = min(MAX_TIMEOUT, 2 * max(watermarks.lag(s) for s in sources))
        return cls(t0=t0, sources=sources, max_delay=max_propagation(dag, root), _timeout=timeout)

    @property
    def timeout(self) -> float:
        return self._timeout

    def check(self, watermarks: Watermarks, now: float) -> Lock:
        mark = watermarks.mark(self.sources, now)
        if self.root_locked_at is None:
            if mark is not None and mark >= self.t0:
                self.root_locked_at = now
            elif now - self.t0 >= self._timeout:
                self.root_locked_at = now
                self.stabilized_by_timeout = True
        if self.root_locked_at is not None and self.impact_locked_at is None:
            target = self.t0 + self.max_delay
            if mark is not None and mark >= target:
                self.impact_locked_at = now
            elif now - target >= self._timeout:
                self.impact_locked_at = now
                self.stabilized_by_timeout = True
        return Lock(
            root_locked=self.root_locked_at is not None,
            impact_locked=self.impact_locked_at is not None,
            stabilized_by_timeout=self.stabilized_by_timeout,
            watermark=mark,
        )
