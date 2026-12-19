import json
import pathlib
import sqlite3
import threading
from datetime import datetime, timezone

try:
    import psycopg
except ImportError:  # pragma: no cover - local stdlib-only tests use SQLite
    psycopg = None

SCHEMA_SQLITE = pathlib.Path(__file__).resolve().parents[1] / "sql" / "schema.sql"
SCHEMA_PG = pathlib.Path(__file__).resolve().parents[1] / "sql" / "schema_pg.sql"

_INIT_LOCK = threading.Lock()
_INITIALIZED_TARGETS: set[str] = set()


class StoreError(Exception):
    """Lỗi tầng lưu trữ (SQLite hoặc PostgreSQL)."""


def is_postgres(target: str) -> bool:
    return isinstance(target, str) and target.startswith(("postgresql://", "postgres://"))


def utc_now():
    """Giờ hiện tại dạng ISO 8601 UTC, cùng kiểu với startsAt trong payload."""
    now = datetime.now(timezone.utc).isoformat(timespec="milliseconds")
    return now.replace("+00:00", "Z")


def _open_sqlite(path: str):
    conn = sqlite3.connect(path, timeout=5, isolation_level=None)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA busy_timeout = 5000")
    return conn


def _open_postgres(dsn: str):
    if psycopg is None:
        raise StoreError("psycopg chưa được cài đặt để kết nối PostgreSQL")
    try:
        return psycopg.connect(dsn, connect_timeout=5, autocommit=False)
    except Exception as exc:
        raise StoreError(f"không kết nối được PostgreSQL: {exc}") from exc


def init_db(target: str) -> None:
    """Khởi tạo schema đúng 1 lần lúc startup (tách khỏi đường đọc/healthcheck)."""
    if is_postgres(target):
        conn = _open_postgres(target)
        try:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_PG.read_text(encoding="utf-8"))
            conn.commit()
        except Exception as exc:
            conn.rollback()
            raise StoreError(f"không khởi tạo được schema PostgreSQL: {exc}") from exc
        finally:
            conn.close()
        with _INIT_LOCK:
            _INITIALIZED_TARGETS.add(target)
        return

    conn = _open_sqlite(target)
    try:
        conn.execute("PRAGMA journal_mode = WAL")
        # Ensure legacy SQLite DBs have NOC columns before schema.sql creates incidents_labeled view
        existing_tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        if "incidents" in existing_tables:
            pre_inc_cols = {row[1] for row in conn.execute("PRAGMA table_info(incidents)")}
            for col_name in ("recovering_since", "acked_at", "acked_by", "op_closed_at", "op_closed_by", "op_note"):
                if col_name not in pre_inc_cols:
                    conn.execute(f"ALTER TABLE incidents ADD COLUMN {col_name} TEXT")
        conn.executescript(SCHEMA_SQLITE.read_text(encoding="utf-8"))
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        ep_columns = {row[1] for row in conn.execute("PRAGMA table_info(episodes)")}
        if "forced_unknown" not in ep_columns:
            conn.execute("ALTER TABLE episodes ADD COLUMN forced_unknown INTEGER NOT NULL DEFAULT 0")
        inc_columns = {row[1] for row in conn.execute("PRAGMA table_info(incidents)")}
        for col_name in ("recovering_since", "acked_at", "acked_by", "op_closed_at", "op_closed_by", "op_note"):
            if col_name not in inc_columns:
                conn.execute(f"ALTER TABLE incidents ADD COLUMN {col_name} TEXT")
        log_columns = {row[1] for row in conn.execute("PRAGMA table_info(notification_log)")}
        for col_name, col_ddl in (("kind", "TEXT"), ("ring", "INTEGER"), ("root_cause", "TEXT"),
                                  ("root_locked", "INTEGER"), ("severity", "TEXT"), ("body", "TEXT")):
            if col_name not in log_columns:  # L31 · E0
                conn.execute(f"ALTER TABLE notification_log ADD COLUMN {col_name} {col_ddl}")
        columns = {row[1] for row in conn.execute("PRAGMA table_info(notifications)")}
        for col_name, col_ddl in (
            ("severity", "TEXT"),
            ("pending_text", "TEXT"),
            ("pending_first", "TEXT"),
            ("pending_due", "TEXT"),
            ("pending_severity", "TEXT"),
            ("merged_ids_json", "TEXT NOT NULL DEFAULT '[]'"),
        ):
            if col_name not in columns:
                conn.execute(f"ALTER TABLE notifications ADD COLUMN {col_name} {col_ddl}")
        if version < 4:  # 2 = ADR-05.6, 3 = notifications.severity, 4 = ENG-08 full DB state
            conn.execute("PRAGMA user_version = 4")
    finally:
        conn.close()
    with _INIT_LOCK:
        _INITIALIZED_TARGETS.add(target)


def _ensure_initialized(target: str) -> None:
    with _INIT_LOCK:
        if target in _INITIALIZED_TARGETS:
            return
    init_db(target)


def connect(target: str):
    """Mở kết nối CSDL (tự khởi tạo đúng 1 lần nếu chưa chạy init_db)."""
    if is_postgres(target):
        _ensure_initialized(target)
        return _open_postgres(target)
    _ensure_initialized(target)
    return _open_sqlite(target)


def check(target: str) -> None:
    """Kiểm tra mở được CSDL và sẵn sàng ghi; không chạy DDL hay ghi dữ liệu."""
    if is_postgres(target):
        conn = _open_postgres(target)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
                cur.fetchone()
            conn.rollback()
        except Exception as exc:
            raise StoreError(f"healthcheck PostgreSQL lỗi: {exc}") from exc
        finally:
            conn.close()
        return

    conn = _open_sqlite(target)
    try:
        conn.execute("BEGIN IMMEDIATE")
        conn.execute("ROLLBACK")
    finally:
        conn.close()


def _is_pg_conn(conn) -> bool:
    return not isinstance(conn, sqlite3.Connection)


def _record_one_sqlite(conn, alert, group_key, received_at):
    """Ghi một alert vào SQLite theo quy tắc episode/event, trả về outcome."""
    row = conn.execute(
        "SELECT id, status FROM episodes WHERE fingerprint = ? AND starts_at = ?",
        (alert["fingerprint"], alert["starts_at"]),
    ).fetchone()
    if row is None:
        # L16: Prometheus restart resets startsAt for an ongoing alert; attach
        # incoming firing/resolved to the currently open episode of the same fingerprint.
        row = conn.execute(
            "SELECT id, status FROM episodes WHERE fingerprint = ? AND status = 'firing'"
            " ORDER BY id DESC LIMIT 1",
            (alert["fingerprint"],),
        ).fetchone()

    if row is None:
        missing_firing = 1 if alert["status"] == "resolved" else 0
        cur = conn.execute(
            """INSERT INTO episodes (fingerprint, starts_at, alertname, host, service,
                   severity, labels_json, annotations_json, status, ends_at,
                   missing_firing, first_received_at, last_received_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                alert["fingerprint"], alert["starts_at"], alert["alertname"],
                alert["host"], alert["service"], alert["severity"],
                json.dumps(alert["labels"], ensure_ascii=False, sort_keys=True),
                json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True),
                alert["status"],
                alert["ends_at"] if alert["status"] == "resolved" else None,
                missing_firing, received_at, received_at,
            ),
        )
        episode_id = cur.lastrowid
        outcome = "resolved_without_firing" if missing_firing else "new"
    else:
        episode_id, current = row
        if alert["status"] == "firing":
            outcome = "repeat" if current == "firing" else "late_firing"
        elif current == "firing":
            outcome = "resolve"
            conn.execute(
                "UPDATE episodes SET status = 'resolved', ends_at = ? WHERE id = ?",
                (alert["ends_at"], episode_id),
            )
            if (alert.get("annotations") or {}).get("close_note"):
                conn.execute(
                    "UPDATE episodes SET annotations_json = ? WHERE id = ?",
                    (json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True), episode_id),
                )
        else:
            outcome = "resolved_repeat"
        conn.execute(
            "UPDATE episodes SET last_received_at = ? WHERE id = ?",
            (received_at, episode_id),
        )
        if alert["status"] == "firing":
            # A resend carries fresh annotations.
            conn.execute(
                "UPDATE episodes SET annotations_json = ? WHERE id = ?",
                (json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True), episode_id),
            )

    conn.execute(
        "UPDATE episodes SET forced_unknown = 0 WHERE fingerprint = ? AND forced_unknown = 1",
        (alert["fingerprint"],),
    )
    conn.execute(
        """INSERT INTO events (episode_id, status, ends_at, received_at, group_key, outcome)
           VALUES (?, ?, ?, ?, ?, ?)""",
        (episode_id, alert["status"], alert["ends_at"], received_at, group_key, outcome),
    )
    return outcome


def _record_one_pg(cur, alert, group_key, received_at):
    """Ghi một alert vào PostgreSQL 16 với khóa hàng FOR UPDATE, trả về outcome."""
    cur.execute(
        "SELECT id, status FROM episodes WHERE fingerprint = %s AND starts_at = %s FOR UPDATE",
        (alert["fingerprint"], alert["starts_at"]),
    )
    row = cur.fetchone()
    if row is None:
        # L16: Prometheus restart resets startsAt for an ongoing alert; attach
        # incoming firing/resolved to the currently open episode of the same fingerprint.
        cur.execute(
            "SELECT id, status FROM episodes WHERE fingerprint = %s AND status = 'firing'"
            " ORDER BY id DESC LIMIT 1 FOR UPDATE",
            (alert["fingerprint"],),
        )
        row = cur.fetchone()

    if row is None:
        missing_firing = 1 if alert["status"] == "resolved" else 0
        cur.execute(
            """INSERT INTO episodes (fingerprint, starts_at, alertname, host, service,
                   severity, labels_json, annotations_json, status, ends_at,
                   missing_firing, first_received_at, last_received_at)
               VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s::jsonb, %s, %s, %s, %s, %s)
               RETURNING id""",
            (
                alert["fingerprint"], alert["starts_at"], alert["alertname"],
                alert["host"], alert["service"], alert["severity"],
                json.dumps(alert["labels"], ensure_ascii=False, sort_keys=True),
                json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True),
                alert["status"],
                alert["ends_at"] if alert["status"] == "resolved" else None,
                missing_firing, received_at, received_at,
            ),
        )
        episode_id = cur.fetchone()[0]
        outcome = "resolved_without_firing" if missing_firing else "new"
    else:
        episode_id, current = row
        if alert["status"] == "firing":
            outcome = "repeat" if current == "firing" else "late_firing"
        elif current == "firing":
            outcome = "resolve"
            cur.execute(
                "UPDATE episodes SET status = 'resolved', ends_at = %s WHERE id = %s",
                (alert["ends_at"], episode_id),
            )
            if (alert.get("annotations") or {}).get("close_note"):
                cur.execute(
                    "UPDATE episodes SET annotations_json = %s::jsonb WHERE id = %s",
                    (json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True), episode_id),
                )
        else:
            outcome = "resolved_repeat"
        cur.execute(
            "UPDATE episodes SET last_received_at = %s WHERE id = %s",
            (received_at, episode_id),
        )
        if alert["status"] == "firing":
            # A resend carries fresh annotations.
            cur.execute(
                "UPDATE episodes SET annotations_json = %s::jsonb WHERE id = %s",
                (json.dumps(alert["annotations"], ensure_ascii=False, sort_keys=True), episode_id),
            )

    cur.execute(
        "UPDATE episodes SET forced_unknown = 0 WHERE fingerprint = %s AND forced_unknown = 1",
        (alert["fingerprint"],),
    )
    cur.execute(
        """INSERT INTO events (episode_id, status, ends_at, received_at, group_key, outcome)
           VALUES (%s, %s, %s, %s, %s, %s)""",
        (episode_id, alert["status"], alert["ends_at"], received_at, group_key, outcome),
    )
    return outcome


def record_alerts(conn, group_key, alerts, received_at=None):
    """Ghi mọi alert của một notification trong MỘT giao dịch: ghi hết hoặc không ghi gì."""
    received_at = received_at or utc_now()
    if _is_pg_conn(conn):
        try:
            with conn.cursor() as cur:
                outcomes = [_record_one_pg(cur, a, group_key, received_at) for a in alerts]
            conn.commit()
            return outcomes
        except Exception:
            conn.rollback()
            raise

    conn.execute("BEGIN IMMEDIATE")
    try:
        outcomes = [_record_one_sqlite(conn, a, group_key, received_at) for a in alerts]
    except Exception:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")
    return outcomes


# ---------------------------------------------------------------------------
# Correlation Engine tables (ADR-05.6): dag_snapshots, incidents,
# incident_episodes (many-to-many), notifications. SQL is written once with
# "?" placeholders; "?j" marks a JSON parameter (JSONB on PostgreSQL).

_INCIDENT_FIELDS = {
    "status", "severity", "root_locked_at", "impact_locked_at",
    "stabilized_by_timeout", "blast_radius_json", "resolved_at",
    "acked_at", "acked_by", "op_closed_at", "op_closed_by", "op_note",
}


def _sql(conn, sql: str) -> str:
    if _is_pg_conn(conn):
        return sql.replace("?j", "%s::jsonb").replace("?", "%s")
    return sql.replace("?j", "?")


def _run(conn, sql, params=(), fetch=None):
    """Run one statement in its own transaction. fetch: None, 'one' or 'all'."""
    sql = _sql(conn, sql)
    if _is_pg_conn(conn):
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                result = cur.fetchone() if fetch == "one" else cur.fetchall() if fetch == "all" else None
            conn.commit()
            return result
        except Exception:
            conn.rollback()
            raise
    cur = conn.execute(sql, params)
    if fetch == "one":
        return cur.fetchone()
    if fetch == "all":
        return cur.fetchall()
    return cur


def _json(value) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True)


def save_dag_snapshot(conn, dag_json: dict, created_at=None) -> str:
    """Store a compiled DAG once per dag_version; returns the version."""
    version = dag_json["dag_version"]
    _run(conn,
         "INSERT INTO dag_snapshots (dag_version, dag_json, created_at) VALUES (?, ?j, ?)"
         " ON CONFLICT (dag_version) DO NOTHING",
         (version, _json(dag_json), created_at or utc_now()))
    return version


def insert_evidence_snapshot(conn, snapshot) -> None:
    """L32 · E1: keep the raw series the correlator decided from (offline replay reads them)."""
    _run(conn, "INSERT INTO evidence_snapshots (taken_at, snapshot_json) VALUES (?, ?j)",
         (float(snapshot.taken_at), snapshot.dumps()))


def latest_evidence_snapshot(conn, at_or_before: float):
    """The newest snapshot taken at or before ``at_or_before`` (epoch seconds), or None."""
    from core.evidence import Snapshot
    row = _run(conn, "SELECT snapshot_json FROM evidence_snapshots WHERE taken_at <= ?"
                     " ORDER BY taken_at DESC, id DESC LIMIT 1", (float(at_or_before),), fetch="one")
    if not row:
        return None
    raw = row[0]
    return Snapshot.from_json(raw if isinstance(raw, dict) else json.loads(raw))


def open_incident(conn, root_cause, dag_version, t0, created_at=None, severity=None) -> int:
    """The open incident of a root, created if there is none yet."""
    row = _run(conn,
               "SELECT id FROM incidents WHERE root_cause = ? AND status = 'open'"
               f" AND {NOT_SEED_INCIDENT}"   # never adopt a demo incident of the same root
               " ORDER BY id DESC LIMIT 1",
               (root_cause,), fetch="one")
    if row is not None:
        return row[0]
    now = created_at or utc_now()
    params = (root_cause, dag_version, severity, t0, now, now)
    insert = ("INSERT INTO incidents (root_cause, dag_version, severity, t0, created_at, updated_at)"
              " VALUES (?, ?, ?, ?, ?, ?)")
    if _is_pg_conn(conn):
        return _run(conn, insert + " RETURNING id", params, fetch="one")[0]
    return _run(conn, insert, params).lastrowid


def update_incident(conn, incident_id, updated_at=None, **fields) -> None:
    unknown = set(fields) - _INCIDENT_FIELDS
    if unknown:
        raise ValueError(f"unknown incident field(s): {sorted(unknown)}")
    if not fields:
        return
    names = sorted(fields)
    values = []
    sets = []
    for name in names:
        value = fields[name]
        if name == "blast_radius_json":
            sets.append(f"{name} = ?j")
            value = value if isinstance(value, str) else _json(value)
        else:
            sets.append(f"{name} = ?")
            if isinstance(value, bool):
                value = int(value)
        values.append(value)
    sets.append("updated_at = ?")
    values.append(updated_at or utc_now())
    _run(conn, f"UPDATE incidents SET {', '.join(sets)} WHERE id = ?", (*values, incident_id))


def resolve_incident(conn, incident_id, resolved_at=None) -> None:
    when = resolved_at or utc_now()
    update_incident(conn, incident_id, updated_at=when, status="resolved", resolved_at=when)


def get_incident(conn, incident_id) -> dict | None:
    row = _run(conn,
               "SELECT id, root_cause, dag_version, status, severity, t0, root_locked_at,"
               " impact_locked_at, stabilized_by_timeout, blast_radius_json, resolved_at,"
               " recovering_since, acked_at, acked_by, op_closed_at, op_closed_by, op_note"
               " FROM incidents WHERE id = ?",
               (incident_id,), fetch="one")
    if row is None:
        return None
    keys = ("id", "root_cause", "dag_version", "status", "severity", "t0", "root_locked_at",
            "impact_locked_at", "stabilized_by_timeout", "blast_radius", "resolved_at",
            "recovering_since", "acked_at", "acked_by", "op_closed_at", "op_closed_by", "op_note")
    record = dict(zip(keys, row))
    for name in ("t0", "root_locked_at", "impact_locked_at", "resolved_at", "recovering_since",
                 "acked_at", "op_closed_at"):
        record[name] = _as_text_time(record[name])
    if isinstance(record["blast_radius"], str):
        record["blast_radius"] = json.loads(record["blast_radius"])
    record["stabilized_by_timeout"] = bool(record["stabilized_by_timeout"])
    return record


def link_episode(conn, incident_id, episode_id, role, linked_at=None) -> None:
    """Attach an episode to an incident. A 'root' link is never downgraded."""
    if role not in ("root", "symptom"):
        raise ValueError("role must be 'root' or 'symptom'")
    _run(conn,
         "INSERT INTO incident_episodes (incident_id, episode_id, role, linked_at) VALUES (?, ?, ?, ?)"
         " ON CONFLICT (incident_id, episode_id) DO UPDATE SET role ="
         " CASE WHEN excluded.role = 'root' THEN 'root' ELSE incident_episodes.role END",
         (incident_id, episode_id, role, linked_at or utc_now()))


def mark_recovering(conn, incident_id, ts) -> None:
    """ENG-07: the root of an open incident is healthy again since ``ts``."""
    _run(conn, "UPDATE incidents SET recovering_since = ?, updated_at = ? WHERE id = ?",
         (ts, ts, incident_id))


def clear_recovering(conn, incident_id, updated_at=None) -> None:
    """ENG-07 & NOC-01: the root failed again; clear recovering_since and reopen NOC ticket if closed."""
    _run(conn,
         "UPDATE incidents SET recovering_since = NULL, op_closed_at = NULL, op_closed_by = NULL,"
         " updated_at = ? WHERE id = ?",
         (updated_at or utc_now(), incident_id))


def reopen_incident(conn, incident_id, updated_at=None) -> None:
    """ENG-07 & NOC-01: reopening an incident automatically reopens its NOC operational ticket."""
    _run(conn,
         "UPDATE incidents SET status = 'open', resolved_at = NULL, op_closed_at = NULL,"
         " op_closed_by = NULL, updated_at = ? WHERE id = ?",
         (updated_at or utc_now(), incident_id))


def ack_incident(conn, incident_id: int, actor: str, at_iso: str | None = None, note: str | None = None) -> dict | None:
    """NOC-01: record operator acknowledgement (idempotent timestamp if already acked)."""
    when = at_iso or utc_now()
    cur = get_incident(conn, incident_id)
    if cur is None:
        return None
    acked_at = cur.get("acked_at") or when
    acked_by = cur.get("acked_by") or actor
    new_note = note.strip() if note and note.strip() else cur.get("op_note")
    update_incident(conn, incident_id, updated_at=when, acked_at=acked_at, acked_by=acked_by, op_note=new_note)
    return get_incident(conn, incident_id)


def close_incident_ticket(conn, incident_id: int, actor: str, at_iso: str | None = None, note: str | None = None) -> dict | None:
    """NOC-01: record explicit human operational closure (auto-populates ACK if unacked)."""
    when = at_iso or utc_now()
    cur = get_incident(conn, incident_id)
    if cur is None:
        return None
    acked_at = cur.get("acked_at") or when
    acked_by = cur.get("acked_by") or actor
    new_note = note.strip() if note and note.strip() else cur.get("op_note")
    update_incident(
        conn,
        incident_id,
        updated_at=when,
        acked_at=acked_at,
        acked_by=acked_by,
        op_closed_at=when,
        op_closed_by=actor,
        op_note=new_note,
    )
    return get_incident(conn, incident_id)


def noc_backlog_counts(conn) -> tuple[int, int]:
    """Return (unacked_count, awaiting_close_count) across non-seed incidents."""
    row = _run(
        conn,
        "SELECT COALESCE(SUM(CASE WHEN acked_at IS NULL AND op_closed_at IS NULL THEN 1 ELSE 0 END), 0),"
        "       COALESCE(SUM(CASE WHEN op_closed_at IS NULL THEN 1 ELSE 0 END), 0)"
        f" FROM incidents WHERE {NOT_SEED_INCIDENT}",
        fetch="one",
    )
    if not row:
        return 0, 0
    return int(row[0] or 0), int(row[1] or 0)


def recently_recovered_incidents(conn, since) -> list[dict]:
    """Resolved incidents whose recovery began at or after ``since``."""
    rows = _run(conn,
                "SELECT id FROM incidents WHERE status = 'resolved' AND recovering_since IS NOT NULL"
                f" AND recovering_since >= ? AND {NOT_SEED_INCIDENT} ORDER BY id",
                (since,), fetch="all")
    return [get_incident(conn, int(r[0])) for r in rows]


def recently_resolved_incident(conn, root_cause, since) -> dict | None:
    """L60: the newest incident on ``root_cause`` that closed at or after ``since``."""
    row = _run(conn,
               "SELECT id FROM incidents WHERE status = 'resolved' AND root_cause = ?"
               f" AND resolved_at >= ? AND {NOT_SEED_INCIDENT} ORDER BY resolved_at DESC, id DESC LIMIT 1",
               (root_cause, since), fetch="one")
    return get_incident(conn, int(row[0])) if row else None


def residual_episode_ids(conn) -> set:
    """ENG-07: firing episodes left as symptoms of an incident closed while recovering."""
    rows = _run(conn,
                "SELECT DISTINCT ie.episode_id FROM incident_episodes ie"
                " JOIN incidents i ON i.id = ie.incident_id"
                " JOIN episodes e ON e.id = ie.episode_id"
                " WHERE i.status = 'resolved' AND i.recovering_since IS NOT NULL"
                " AND ie.role = 'symptom' AND e.status = 'firing'"
                " AND NOT EXISTS (SELECT 1 FROM incident_episodes o JOIN incidents oi ON oi.id = o.incident_id"
                "                 WHERE o.episode_id = ie.episode_id AND oi.status = 'open')",
                fetch="all")
    return {int(r[0]) for r in rows}


def unlink_episode(conn, incident_id, episode_id) -> None:
    """Detach an episode from an incident (ENG-05: moving it to another open incident)."""
    _run(conn, "DELETE FROM incident_episodes WHERE incident_id = ? AND episode_id = ?",
         (incident_id, episode_id))


def open_incidents_of_episode(conn, episode_id) -> list[int]:
    rows = _run(conn,
                "SELECT ie.incident_id FROM incident_episodes ie JOIN incidents i ON i.id = ie.incident_id"
                " WHERE ie.episode_id = ? AND i.status = 'open' ORDER BY ie.incident_id",
                (episode_id,), fetch="all")
    return [int(r[0]) for r in rows]


def episodes_of_incident(conn, incident_id) -> list[tuple[int, str]]:
    rows = _run(conn,
                "SELECT episode_id, role FROM incident_episodes WHERE incident_id = ? ORDER BY episode_id",
                (incident_id,), fetch="all")
    return [(int(r[0]), r[1]) for r in rows]


def incidents_of_episode(conn, episode_id) -> list[int]:
    rows = _run(conn,
                "SELECT incident_id FROM incident_episodes WHERE episode_id = ? ORDER BY incident_id",
                (episode_id,), fetch="all")
    return [int(r[0]) for r in rows]


def get_notification(conn, incident_id, channel) -> tuple[str, str] | None:
    """(message_id, last_sent_hash) of the card already sent for an incident."""
    row = _run(conn,
               "SELECT message_id, last_sent_hash FROM notifications WHERE incident_id = ? AND channel = ?",
               (incident_id, channel), fetch="one")
    return (row[0], row[1]) if row else None


def upsert_notification(conn, incident_id, channel, message_id, sent_hash, updated_at=None,
                        severity=None) -> None:
    _run(conn,
         "INSERT INTO notifications (incident_id, channel, message_id, last_sent_hash, updated_at, severity)"
         " VALUES (?, ?, ?, ?, ?, ?)"
         " ON CONFLICT (incident_id, channel) DO UPDATE SET message_id = excluded.message_id,"
         " last_sent_hash = excluded.last_sent_hash, updated_at = excluded.updated_at,"
         " severity = COALESCE(excluded.severity, notifications.severity),"
         " pending_text = NULL, pending_first = NULL, pending_due = NULL, pending_severity = NULL",
         (incident_id, channel, str(message_id), sent_hash, updated_at or utc_now(), severity))


def insert_notification_log(conn, rows) -> None:
    """C1: rows of (incident_id, channel, action, ok, error, sent_at, text_hash), optionally
    followed by the L31 · E0 ledger (kind, ring, root_cause, root_locked, severity, body)."""
    pg = _is_pg_conn(conn)

    def flag(v):
        return None if v is None else (bool(v) if pg else int(bool(v)))
    for row in rows:
        incident_id, channel, action, ok, error, sent_at, digest = row[:7]
        kind, ring, root, locked, severity, body = (tuple(row[7:13]) + (None,) * 6)[:6]
        _run(conn,
             "INSERT INTO notification_log (incident_id, channel, action, ok, error, sent_at, text_hash,"
             " kind, ring, root_cause, root_locked, severity, body)"
             " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
             (incident_id, channel, action, flag(ok), error, sent_at, digest,
              kind, flag(ring), root, flag(locked), severity, body))


def set_pending_notification(conn, incident_id, channel, severity, pending_text, pending_first,
                             pending_due, pending_severity, updated_at=None) -> None:
    _run(conn,
         "UPDATE notifications SET severity = COALESCE(?, severity), pending_text = ?,"
         " pending_first = ?, pending_due = ?, pending_severity = ?, updated_at = ?"
         " WHERE incident_id = ? AND channel = ?",
         (severity, pending_text, pending_first, pending_due, pending_severity,
          updated_at or utc_now(), incident_id, channel))


def clear_pending_notification(conn, incident_id, channel, updated_at=None) -> None:
    _run(conn,
         "UPDATE notifications SET pending_text = NULL, pending_first = NULL,"
         " pending_due = NULL, pending_severity = NULL, updated_at = ?"
         " WHERE incident_id = ? AND channel = ?",
         (updated_at or utc_now(), incident_id, channel))


def set_meta(conn, key: str, value: str, updated_at=None) -> None:
    _run(conn,
         "INSERT INTO engine_meta (key, value, updated_at) VALUES (?, ?, ?)"
         " ON CONFLICT (key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
         (key, str(value), updated_at or utc_now()))


def get_meta(conn, key: str) -> str | None:
    row = _run(conn, "SELECT value FROM engine_meta WHERE key = ?", (key,), fetch="one")
    return str(row[0]) if row is not None else None


def get_card_state(conn, incident_id, channel) -> dict | None:
    """What a restarted Notifier needs to resume a card: message, hash, the
    severity it was last sent at (or the incident's, for rows written before
    ENG-04) and whether the incident is still open."""
    row = _run(conn,
               "SELECT n.message_id, n.last_sent_hash, n.severity, i.severity, i.status"
               " FROM notifications n JOIN incidents i ON i.id = n.incident_id"
               " WHERE n.incident_id = ? AND n.channel = ?",
               (incident_id, channel), fetch="one")
    if row is None:
        return None
    return {"message_id": row[0], "sent_hash": row[1],
            "severity": (row[2] or row[3] or "warning").lower(), "status": row[4]}


# ---------------------------------------------------------------------------
# Engine pipeline reads (spec v12, section 3).

_EPISODE_KEYS = ("id", "fingerprint", "starts_at", "alertname", "host", "service",
                 "severity", "labels", "annotations", "forced_unknown", "last_received_at")


def _as_text_time(value):
    """TIMESTAMPTZ comes back as datetime on PostgreSQL; keep ISO 8601 UTC text everywhere."""
    if isinstance(value, datetime):
        stamp = value.astimezone(timezone.utc).isoformat(timespec="milliseconds")
        return stamp.replace("+00:00", "Z")
    return value


def _as_json(value):
    if isinstance(value, str):
        return json.loads(value)
    return value if value is not None else {}


# Demo rows of src/engine/tests/fixtures/seed_incidents.sql (DSH-12b).
# The Engine never reads them back: no correlation, no hydration, no Telegram.
# Alertmanager fingerprints are hex, so the "seed-" prefix cannot clash.
SEED_DAG_VERSION = "seed-dsh12"
NOT_SEED_EPISODE = "substr(fingerprint, 1, 5) <> 'seed-'"
NOT_SEED_INCIDENT = f"dag_version <> '{SEED_DAG_VERSION}'"


def firing_episodes(conn) -> list[dict]:
    """Every episode still firing, oldest first."""
    rows = _run(conn,
                "SELECT id, fingerprint, starts_at, alertname, host, service, severity,"
                " labels_json, annotations_json, forced_unknown, last_received_at"
                " FROM episodes WHERE status = 'firing'"
                f" AND {NOT_SEED_EPISODE}"
                " ORDER BY starts_at, id",
                fetch="all")
    out = []
    for row in rows:
        record = dict(zip(_EPISODE_KEYS, row))
        record["id"] = int(record["id"])
        record["starts_at"] = _as_text_time(record["starts_at"])
        record["labels"] = _as_json(record["labels"])
        record["annotations"] = _as_json(record["annotations"])
        record["forced_unknown"] = bool(record["forced_unknown"])
        record["last_received_at"] = _as_text_time(record["last_received_at"])
        out.append(record)
    return out


def episodes_started_between(conn, lo, hi) -> list[dict]:
    """L34 · E3: every episode (firing or resolved) that started in [lo, hi), oldest first."""
    rows = _run(conn,
                "SELECT id, alertname, starts_at, ends_at, status, labels_json FROM episodes"
                f" WHERE starts_at >= ? AND starts_at < ? AND {NOT_SEED_EPISODE}"
                " ORDER BY starts_at, id",
                (lo, hi), fetch="all")
    return [{"id": int(r[0]), "alertname": r[1], "starts_at": _as_text_time(r[2]),
             "ends_at": _as_text_time(r[3]), "status": r[4], "labels": _as_json(r[5])} for r in rows]


def set_forced_unknown(conn, fingerprints) -> None:
    fps = sorted({str(fp) for fp in fingerprints if fp})
    for fp in fps:
        _run(conn,
             "UPDATE episodes SET forced_unknown = 1 WHERE status = 'firing' AND fingerprint = ?",
             (fp,))


def forced_unknown_fingerprints(conn) -> set[str]:
    rows = _run(conn,
                "SELECT DISTINCT fingerprint FROM episodes WHERE status = 'firing' AND forced_unknown = 1"
                f" AND {NOT_SEED_EPISODE}",
                fetch="all")
    return {str(r[0]) for r in rows}


def episode_watermark_rows(conn) -> list[dict]:
    """Event-time fields of every stored episode, to rebuild per-source watermarks."""
    rows = _run(conn,
                f"SELECT alertname, status, starts_at, ends_at, labels_json FROM episodes WHERE {NOT_SEED_EPISODE}"
                " ORDER BY id",
                fetch="all")
    return [{
        "alertname": r[0],
        "status": r[1],
        "starts_at": _as_text_time(r[2]),
        "ends_at": _as_text_time(r[3]),
        "labels": _as_json(r[4]),
    } for r in rows]


def active_symptom_graces(conn, cutoff_iso: str) -> list[tuple[int, str]]:
    """(episode_id, incident.resolved_at) for symptom episodes of recently resolved incidents."""
    rows = _run(conn,
                "SELECT ie.episode_id, i.resolved_at FROM incident_episodes ie"
                " JOIN incidents i ON i.id = ie.incident_id"
                " WHERE ie.role = 'symptom' AND i.status = 'resolved'"
                f" AND i.{NOT_SEED_INCIDENT}"
                "   AND i.resolved_at IS NOT NULL AND i.resolved_at > ?"
                " ORDER BY i.id ASC",
                (cutoff_iso,), fetch="all")
    return [(int(r[0]), _as_text_time(r[1])) for r in rows]


def all_notifications_state(conn, channel: str) -> list[dict]:
    """Every persisted card and pending coalesced edit."""
    rows = _run(conn,
                "SELECT n.incident_id, n.message_id, n.last_sent_hash, n.severity,"
                " n.pending_text, n.pending_first, n.pending_due, n.pending_severity,"
                " i.root_cause, i.severity, i.status"
                " FROM notifications n JOIN incidents i ON i.id = n.incident_id"
                " WHERE n.channel = ? ORDER BY n.incident_id ASC",
                (channel,), fetch="all")
    out = []
    for r in rows:
        out.append({
            "incident_id": int(r[0]),
            "message_id": str(r[1]),
            "sent_hash": r[2],
            "severity": (r[3] or r[9] or "warning").lower(),
            "pending_text": r[4],
            "pending_first": _as_text_time(r[5]),
            "pending_due": _as_text_time(r[6]),
            "pending_severity": (r[7] or r[3] or r[9] or "warning").lower(),
            "root_cause": r[8],
            "status": r[10],
        })
    return out


def linked_episodes(conn, incident_id) -> list[dict]:
    """Name fields of every episode linked to an incident, for its card."""
    rows = _run(conn,
                "SELECT e.alertname, e.host, e.service, e.annotations_json FROM incident_episodes ie"
                " JOIN episodes e ON e.id = ie.episode_id WHERE ie.incident_id = ?"
                " ORDER BY e.starts_at, e.id",
                (incident_id,), fetch="all")
    return [{"alertname": r[0], "host": r[1], "service": r[2], "annotations": _as_json(r[3])}
            for r in rows]


def open_incidents(conn) -> list[dict]:
    rows = _run(conn, f"SELECT id FROM incidents WHERE status = 'open' AND {NOT_SEED_INCIDENT} ORDER BY id",
                fetch="all")
    return [get_incident(conn, int(r[0])) for r in rows]


def relocate_root(conn, incident_id, new_root, t0, updated_at=None, allow_locked=False) -> bool:
    """Move an incident to an earlier root cause, keeping its id (and its card).

    Only allowed while the root is not locked by the watermark
    (``root_locked_at IS NULL``). Former root links become symptoms. Returns
    False when the incident is already locked or closed. ``allow_locked`` (L52, a
    lost-observation card turning into its own node's outage) moves a locked one
    too and clears the lock, so that the watermark locks the new root afresh.
    """
    when = updated_at or utc_now()
    sql = _sql(conn,
               "UPDATE incidents SET root_cause = ?, t0 = ?, updated_at = ?"
               + (", root_locked_at = NULL" if allow_locked else "")
               + " WHERE id = ? AND status = 'open'"
               + ("" if allow_locked else " AND root_locked_at IS NULL"))
    params = (new_root, t0, when, incident_id)
    if _is_pg_conn(conn):
        try:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                moved = cur.rowcount == 1
                if moved:
                    cur.execute("UPDATE incident_episodes SET role = 'symptom' WHERE incident_id = %s",
                                (incident_id,))
            conn.commit()
            return moved
        except Exception:
            conn.rollback()
            raise
    conn.execute("BEGIN IMMEDIATE")
    try:
        moved = conn.execute(sql, params).rowcount == 1
        if moved:
            conn.execute("UPDATE incident_episodes SET role = 'symptom' WHERE incident_id = ?",
                         (incident_id,))
    except Exception:
        conn.execute("ROLLBACK")
        raise
    conn.execute("COMMIT")
    return moved
