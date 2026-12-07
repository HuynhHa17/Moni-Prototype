import json
import pathlib
import sqlite3
import threading
from datetime import datetime, timezone

try:
    import psycopg
except ImportError:  # pragma: no cover - local stdlib-only tests use SQLite
    psycopg = None

SCHEMA_SQLITE = pathlib.Path(__file__).with_name("schema.sql")
SCHEMA_PG = pathlib.Path(__file__).with_name("schema_pg.sql")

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
        conn.executescript(SCHEMA_SQLITE.read_text(encoding="utf-8"))
        version = conn.execute("PRAGMA user_version").fetchone()[0]
        columns = {row[1] for row in conn.execute("PRAGMA table_info(notifications)")}
        if "severity" not in columns:  # ENG-04, databases created before it
            conn.execute("ALTER TABLE notifications ADD COLUMN severity TEXT")
        if version < 3:  # 2 = incident tables of ADR-05.6, 3 = notifications.severity
            conn.execute("PRAGMA user_version = 3")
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
        else:
            outcome = "resolved_repeat"
        conn.execute(
            "UPDATE episodes SET last_received_at = ? WHERE id = ?",
            (received_at, episode_id),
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
        else:
            outcome = "resolved_repeat"
        cur.execute(
            "UPDATE episodes SET last_received_at = %s WHERE id = %s",
            (received_at, episode_id),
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
    "stabilized_by_timeout", "flapping", "blast_radius_json", "resolved_at",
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


def open_incident(conn, root_cause, dag_version, t0, created_at=None, severity=None) -> int:
    """The open incident of a root, created if there is none yet."""
    row = _run(conn,
               "SELECT id FROM incidents WHERE root_cause = ? AND status = 'open'"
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
               " impact_locked_at, stabilized_by_timeout, flapping, blast_radius_json, resolved_at"
               " FROM incidents WHERE id = ?",
               (incident_id,), fetch="one")
    if row is None:
        return None
    keys = ("id", "root_cause", "dag_version", "status", "severity", "t0", "root_locked_at",
            "impact_locked_at", "stabilized_by_timeout", "flapping", "blast_radius", "resolved_at")
    record = dict(zip(keys, row))
    for name in ("t0", "root_locked_at", "impact_locked_at", "resolved_at"):
        record[name] = _as_text_time(record[name])
    if isinstance(record["blast_radius"], str):
        record["blast_radius"] = json.loads(record["blast_radius"])
    record["stabilized_by_timeout"] = bool(record["stabilized_by_timeout"])
    record["flapping"] = bool(record["flapping"])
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
         " severity = COALESCE(excluded.severity, notifications.severity)",
         (incident_id, channel, str(message_id), sent_hash, updated_at or utc_now(), severity))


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
                 "severity", "labels", "annotations")


def _as_text_time(value):
    """TIMESTAMPTZ comes back as datetime on PostgreSQL; keep ISO 8601 UTC text everywhere."""
    if isinstance(value, datetime):
        stamp = value.astimezone(timezone.utc).isoformat(timespec="milliseconds")
        return stamp.replace("+00:00", "Z")
    return value


def _as_json(value):
    if isinstance(value, str):
        return json.loads(value)
    return value or {}


def firing_episodes(conn) -> list[dict]:
    """Every episode still firing, oldest first."""
    rows = _run(conn,
                "SELECT id, fingerprint, starts_at, alertname, host, service, severity,"
                " labels_json, annotations_json FROM episodes WHERE status = 'firing'"
                " ORDER BY starts_at, id",
                fetch="all")
    out = []
    for row in rows:
        record = dict(zip(_EPISODE_KEYS, row))
        record["id"] = int(record["id"])
        record["starts_at"] = _as_text_time(record["starts_at"])
        record["labels"] = _as_json(record["labels"])
        record["annotations"] = _as_json(record["annotations"])
        out.append(record)
    return out


def linked_episodes(conn, incident_id) -> list[dict]:
    """Name fields of every episode linked to an incident, for its card."""
    rows = _run(conn,
                "SELECT e.alertname, e.host, e.service FROM incident_episodes ie"
                " JOIN episodes e ON e.id = ie.episode_id WHERE ie.incident_id = ?"
                " ORDER BY e.starts_at, e.id",
                (incident_id,), fetch="all")
    return [{"alertname": r[0], "host": r[1], "service": r[2]} for r in rows]


def open_incidents(conn) -> list[dict]:
    rows = _run(conn, "SELECT id FROM incidents WHERE status = 'open' ORDER BY id", fetch="all")
    return [get_incident(conn, int(r[0])) for r in rows]


def relocate_root(conn, incident_id, new_root, t0, updated_at=None) -> bool:
    """Move an incident to an earlier root cause, keeping its id (and its card).

    Only allowed while the root is not locked by the watermark
    (``root_locked_at IS NULL``). Former root links become symptoms. Returns
    False when the incident is already locked or closed.
    """
    when = updated_at or utc_now()
    sql = _sql(conn,
               "UPDATE incidents SET root_cause = ?, t0 = ?, updated_at = ?"
               " WHERE id = ? AND status = 'open' AND root_locked_at IS NULL")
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
