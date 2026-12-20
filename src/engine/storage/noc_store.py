"""NOC Operational Persistence Queries (NOC-01: ACK, CLOSE & Backlog Counters).

Separated from core episode/incident DDL & CRUD in ``storage.store`` so operational
ticket transitions remain modular and easy to audit.
"""

from __future__ import annotations


def ack_incident(store_mod, conn, incident_id: int, actor: str, at_iso: str | None = None, note: str | None = None) -> dict | None:
    """Record operator acknowledgement (preserves original ``acked_at`` if already acknowledged)."""
    when = at_iso or store_mod.utc_now()
    cur = store_mod.get_incident(conn, incident_id)
    if cur is None:
        return None
    acked_at = cur.get("acked_at") or when
    acked_by = cur.get("acked_by") or actor
    new_note = note.strip() if note and note.strip() else cur.get("op_note")
    store_mod.update_incident(conn, incident_id, updated_at=when, acked_at=acked_at, acked_by=acked_by, op_note=new_note)
    return store_mod.get_incident(conn, incident_id)


def close_incident_ticket(store_mod, conn, incident_id: int, actor: str, at_iso: str | None = None, note: str | None = None) -> dict | None:
    """Record explicit human operational closure (auto-populates ACK if unacknowledged)."""
    when = at_iso or store_mod.utc_now()
    cur = store_mod.get_incident(conn, incident_id)
    if cur is None:
        return None
    acked_at = cur.get("acked_at") or when
    acked_by = cur.get("acked_by") or actor
    new_note = note.strip() if note and note.strip() else cur.get("op_note")
    store_mod.update_incident(
        conn,
        incident_id,
        updated_at=when,
        acked_at=acked_at,
        acked_by=acked_by,
        op_closed_at=when,
        op_closed_by=actor,
        op_note=new_note,
    )
    return store_mod.get_incident(conn, incident_id)


def noc_backlog_counts(store_mod, conn) -> tuple[int, int]:
    """Return ``(unacked_count, awaiting_close_count)`` across non-seed incidents."""
    row = store_mod._run(
        conn,
        "SELECT COALESCE(SUM(CASE WHEN acked_at IS NULL AND op_closed_at IS NULL THEN 1 ELSE 0 END), 0),"
        "       COALESCE(SUM(CASE WHEN op_closed_at IS NULL THEN 1 ELSE 0 END), 0)"
        f" FROM incidents WHERE {store_mod.NOT_SEED_INCIDENT}",
        fetch="one",
    )
    if not row:
        return 0, 0
    return int(row[0] or 0), int(row[1] or 0)
