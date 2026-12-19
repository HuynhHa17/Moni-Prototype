"""Domain models, constants, and pure helpers for the Correlation Engine (spec v12, section 3).

Keeps core incident domain definitions isolated from HTTP transport, database DDL, and Telegram I/O.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from core.clock import parse_time
from core.dag import Dag

WATCHDOG = "Watchdog"
STATE_LABEL = "moni_state"   # down (default) | unknown | anomaly
ANOMALY = "anomaly"
ANOMALY_PREFIX = "anomaly:"
VALID_STATES = frozenset({"down", "unknown", ANOMALY})
NODE_LABELS = ("node", "service", "container_label_com_docker_compose_service", "host")
OUT_OF_BAND_PATHS = frozenset({"public", "public_api"})
SEVERITY_ORDER = ("info", "warning", "critical")
BYPASS_ALERTS = frozenset({
    "EngineDown",
    "EngineLagging",
    "EngineFailOpenRelay",
    "EngineTelegramSendFailing",
    "AlertmanagerNotificationFailed",
})

# L34 · E3 precursor window parameters (seconds)
PRECURSOR_WINDOW = 1800.0
PRECURSOR_MIN_LEAD = 15.0
PRECURSOR_MAX_GAP = 300.0

# Recovery stagger, recovery hold (ENG-07), and flap/chain folding windows (ENG-01, L60)
RECOVERY_GRACE = 30.0
RECOVERY_HOLD = 900.0
ANOMALY_REOPEN_WINDOW = 1800.0
ANOMALY_CHAIN_WINDOW = 180.0
ANOMALY_CHAIN_SKEW = 30.0


@dataclass
class IncidentView:
    """Immutable-by-convention projection of one correlated incident ready for card rendering."""

    incident_id: int
    root_cause: str
    root_node: str | None
    t0: str
    status: str = "open"
    severity: str = "warning"
    blast_radius: dict = field(default_factory=dict)
    alerts: list = field(default_factory=list)
    keys: list = field(default_factory=list)
    created: bool = False
    relocated_from: str | None = None
    merged_into: int | None = None
    superseded_by: int | None = None
    superseded_root: str = ""
    episode_ids: list = field(default_factory=list)
    root_locked: bool = False
    impact_locked: bool = False
    stabilized_by_timeout: bool = False
    dag_version: str = ""
    simulated: tuple = ()
    recovering_since: str | None = None
    consequences: list = field(default_factory=list)
    residual: list = field(default_factory=list)
    closed_at: str | None = None
    close_note: str | None = None
    evidence_note: str = ""
    precursors: list = field(default_factory=list)
    flaps: int = 0
    acked_at: str | None = None
    acked_by: str | None = None
    op_closed_at: str | None = None
    op_closed_by: str | None = None
    op_note: str | None = None
    show_noc_warning: bool = False

    @property
    def kind(self) -> str:
        return ANOMALY if self.root_cause.startswith(ANOMALY_PREFIX) else "incident"

    def card(self) -> dict:
        return {
            "kind": self.kind,
            "incident_id": self.incident_id,
            "root_cause": self.root_cause,
            "status": self.status,
            "severity": self.severity,
            "blast_radius": self.blast_radius,
            "alerts": self.alerts,
            "root_locked": self.root_locked,
            "impact_locked": self.impact_locked,
            "stabilized_by_timeout": self.stabilized_by_timeout,
            "t0": self.t0,
            "dag_version": self.dag_version,
            "simulated": list(self.simulated),
            "recovering_since": self.recovering_since,
            "consequences": list(self.consequences),
            "residual": list(self.residual),
            "closed_at": self.closed_at,
            "close_note": self.close_note,
            "evidence_note": self.evidence_note,
            "precursors": list(self.precursors),
            "flapping": self.flaps > 0,
            "flaps": self.flaps,
            "acked_at": self.acked_at,
            "acked_by": self.acked_by,
            "op_closed_at": self.op_closed_at,
            "op_closed_by": self.op_closed_by,
            "op_note": self.op_note,
            "show_noc_warning": self.show_noc_warning,
        }

    def reply_markup(self) -> dict | None:
        from delivery.cards import card_reply_markup
        if self.superseded_by is not None or self.merged_into is not None:
            return {"inline_keyboard": []}
        return card_reply_markup(self.card())

    def text(self) -> str:
        from delivery.cards import render_card
        if self.superseded_by is not None:
            return (
                f"↪ Sự cố #{self.incident_id} ({self.root_cause}) được thay thế bởi sự cố "
                f"#{self.superseded_by} (gốc mới: {self.superseded_root}); các cảnh báo vẫn đang firing."
            )
        if self.merged_into is not None:
            return (
                f"↪ Sự cố #{self.incident_id} ({self.root_cause}) đã gộp vào sự cố "
                f"#{self.merged_into}: gốc thật nằm ở tầng dưới."
            )
        return render_card(self.card())


def _empty_dag() -> Dag:
    return Dag(nodes={}, edges=[])


def _max_severity(values) -> str:
    best = "warning" if not values else "info"
    for value in values:
        value = (value or "warning").lower()
        if value in SEVERITY_ORDER and SEVERITY_ORDER.index(value) > SEVERITY_ORDER.index(best):
            best = value
    return best


def episode_key(fingerprint: str, starts_at: str) -> tuple:
    """(fingerprint, startsAt) compared by instant, not by text."""
    try:
        return fingerprint, round(parse_time(starts_at), 3)
    except (TypeError, ValueError):
        return fingerprint, starts_at


def _alert_name(ep: dict) -> str:
    """``Alert@service``, else ``Alert@host`` (or ``Alert@host/<compose_service>``)."""
    where = ep.get("service") or ep.get("host")
    container = (ep.get("labels") or {}).get("container_label_com_docker_compose_service")
    if container and not ep.get("service") and ep.get("host"):
        where = f"{ep['host']}/{container}"
    return f"{ep['alertname']}@{where}" if where else ep["alertname"]
