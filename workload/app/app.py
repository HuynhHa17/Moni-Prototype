"""Lightweight stateful workload app for Moni-Prototype (WKL / CLD).

Runs on VM2 in read-write primary mode (APP_READ_ONLY=0) and on EC2 in
read-only replica mode (APP_READ_ONLY=1) backed by PostgreSQL streaming
replication. Stdlib HTTP server + psycopg keeps RSS around ~25-32 MiB on
1 GiB t3.micro instances.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
from collections import Counter
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

try:
    import psycopg
except ImportError:  # unit tests inject a fake connect_fn without libpq installed
    psycopg = None

log = logging.getLogger("moni-app")

APP_VERSION = "1.0.0"
LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
MAX_BODY = 64 * 1024

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS notes (
    id         BIGSERIAL PRIMARY KEY,
    title      TEXT        NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
"""


class AppMetrics:
    """Thread-safe Prometheus text exposition metrics compatible with Moni SLO/anomaly rules."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.requests: Counter[tuple[str, str, str]] = Counter()
        self.hist_buckets: dict[str, list[int]] = {}
        self.hist_sum: dict[str, float] = {}
        self.hist_count: dict[str, int] = {}
        self.db_up: int = 0
        self.read_only: int = 0
        self.replication_lag_seconds: float = 0.0

    def observe(self, method: str, path: str, status: int, duration: float) -> None:
        code = str(status)
        with self._lock:
            self.requests[(method, path, code)] += 1
            buckets = self.hist_buckets.setdefault(path, [0] * (len(LATENCY_BUCKETS) + 1))
            for idx, bound in enumerate(LATENCY_BUCKETS):
                if duration <= bound:
                    buckets[idx] += 1
            buckets[-1] += 1
            self.hist_sum[path] = self.hist_sum.get(path, 0.0) + duration
            self.hist_count[path] = self.hist_count.get(path, 0) + 1

    def set_db_state(self, up: bool, read_only: bool, lag_seconds: float = 0.0) -> None:
        with self._lock:
            self.db_up = 1 if up else 0
            self.read_only = 1 if read_only else 0
            self.replication_lag_seconds = max(0.0, float(lag_seconds))

    def render(self) -> str:
        lines = [
            "# HELP http_requests_total Total HTTP requests served by moni-app.",
            "# TYPE http_requests_total counter",
        ]
        with self._lock:
            for (method, path, status), count in sorted(self.requests.items()):
                lines.append(
                    f'http_requests_total{{method="{method}",path="{path}",status="{status}"}} {count}'
                )
            lines.extend([
                "# HELP http_request_duration_seconds HTTP request latency histogram.",
                "# TYPE http_request_duration_seconds histogram",
            ])
            for path, counts in sorted(self.hist_buckets.items()):
                for bound, count in zip(LATENCY_BUCKETS, counts[:-1]):
                    lines.append(
                        f'http_request_duration_seconds_bucket{{path="{path}",le="{bound}"}} {count}'
                    )
                lines.append(
                    f'http_request_duration_seconds_bucket{{path="{path}",le="+Inf"}} {counts[-1]}'
                )
                lines.append(
                    f'http_request_duration_seconds_sum{{path="{path}"}} {self.hist_sum.get(path, 0.0):.6f}'
                )
                lines.append(
                    f'http_request_duration_seconds_count{{path="{path}"}} {self.hist_count.get(path, 0)}'
                )
            lines.extend([
                "# HELP moni_app_db_up 1 when the workload PostgreSQL database is reachable.",
                "# TYPE moni_app_db_up gauge",
                f"moni_app_db_up {self.db_up}",
                "# HELP moni_app_read_only 1 when running in read-only replica mode, 0 on primary.",
                "# TYPE moni_app_read_only gauge",
                f"moni_app_read_only {self.read_only}",
                "# HELP moni_app_pg_replication_lag_seconds PostgreSQL streaming replication replay lag in seconds.",
                "# TYPE moni_app_pg_replication_lag_seconds gauge",
                f"moni_app_pg_replication_lag_seconds {self.replication_lag_seconds:.3f}",
            ])
        return "\n".join(lines) + "\n"


class WorkloadStore:
    """PostgreSQL data access supporting primary (RW) and replica (RO) modes."""

    def __init__(self, dsn: str, read_only: bool = False, connect_fn=None) -> None:
        self.dsn = dsn
        self.read_only = read_only
        self._connect = connect_fn

    def connect(self):
        if self._connect is not None:
            return self._connect(self.dsn, connect_timeout=3)
        if psycopg is None:
            raise RuntimeError("psycopg is required to connect to PostgreSQL")
        return psycopg.connect(self.dsn, connect_timeout=3)

    def ensure_schema(self) -> None:
        if self.read_only:
            return
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute(SCHEMA_SQL)
                cur.execute("SELECT COUNT(*) FROM notes")
                if cur.fetchone()[0] == 0:
                    cur.executemany(
                        "INSERT INTO notes (title) VALUES (%s)",
                        [("Moni On-Prem Primary Ready",), ("PostgreSQL WAL Streaming Enabled",), ("Hybrid Failover Target",)],
                    )
            conn.commit()

    def check_health(self) -> tuple[bool, float, str]:
        """Return (healthy, replication_lag_seconds, detail)."""
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT pg_is_in_recovery(), COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())), 0.0)")
                in_recovery, lag = cur.fetchone()
        lag_val = max(0.0, float(lag or 0.0)) if in_recovery else 0.0
        if self.read_only and not in_recovery:
            return False, lag_val, "replica expected pg_is_in_recovery()=true"
        return True, lag_val, "ok"

    def info(self) -> dict:
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM notes")
                count = int(cur.fetchone()[0])
                cur.execute("SELECT pg_is_in_recovery(), COALESCE(EXTRACT(EPOCH FROM (now() - pg_last_xact_replay_timestamp())), 0.0)")
                in_recovery, lag = cur.fetchone()
        return {
            "service": "moni-app",
            "version": APP_VERSION,
            "hostname": socket.gethostname(),
            "mode": "read-only" if (self.read_only or in_recovery) else "primary",
            "items_count": count,
            "replication_lag_seconds": round(max(0.0, float(lag or 0.0)), 3) if in_recovery else 0.0,
        }

    def list_items(self, limit: int = 50) -> list[dict]:
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT id, title, created_at FROM notes ORDER BY id DESC LIMIT %s",
                    (limit,),
                )
                rows = cur.fetchall()
        return [
            {
                "id": int(r[0]),
                "title": r[1],
                "created_at": r[2].isoformat() if hasattr(r[2], "isoformat") else str(r[2]),
            }
            for r in rows
        ]

    def create_item(self, title: str) -> dict:
        if self.read_only:
            raise PermissionError("read-only replica mode")
        clean = title.strip()
        if not clean:
            raise ValueError("title is required")
        with self.connect() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO notes (title) VALUES (%s) RETURNING id, title, created_at",
                    (clean[:200],),
                )
                row = cur.fetchone()
            conn.commit()
        return {
            "id": int(row[0]),
            "title": row[1],
            "created_at": row[2].isoformat() if hasattr(row[2], "isoformat") else str(row[2]),
        }


def make_app_handler(store: WorkloadStore, metrics: AppMetrics):
    class AppHandler(BaseHTTPRequestHandler):
        server_version = "moni-app"

        def log_message(self, fmt, *args):
            log.debug(fmt, *args)

        def _reply(self, status: int, payload: dict | list, path: str) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            started = time.monotonic()
            path = urlsplit(self.path).path
            status = 500
            try:
                if path == "/healthz":
                    ok, lag, detail = store.check_health()
                    metrics.set_db_state(ok, store.read_only, lag)
                    status = 200 if ok else 503
                    return self._reply(status, {
                        "status": "ok" if ok else "unhealthy",
                        "mode": "read-only" if store.read_only else "primary",
                        "db": "up" if ok else detail,
                        "replication_lag_seconds": round(lag, 3),
                    }, path)
                if path == "/api/info":
                    data = store.info()
                    metrics.set_db_state(True, store.read_only, data["replication_lag_seconds"])
                    status = 200
                    return self._reply(status, data, path)
                if path == "/api/items":
                    items = store.list_items()
                    metrics.set_db_state(True, store.read_only)
                    status = 200
                    return self._reply(status, {"items": items, "read_only": store.read_only}, path)
                status = 404
                return self._reply(status, {"error": "not found"}, path)
            except Exception as exc:
                metrics.set_db_state(False, store.read_only)
                status = 503
                return self._reply(status, {"error": f"database unavailable: {type(exc).__name__}"}, path)
            finally:
                metrics.observe("GET", path, status, time.monotonic() - started)

        def do_POST(self):
            started = time.monotonic()
            path = urlsplit(self.path).path
            status = 500
            try:
                if path != "/api/items":
                    status = 404
                    return self._reply(status, {"error": "not found"}, path)
                if store.read_only:
                    status = 503
                    return self._reply(status, {
                        "error": "read-only replica mode: writes disabled while on-prem primary is unreachable",
                    }, path)
                length = int(self.headers.get("Content-Length") or 0)
                if length > MAX_BODY:
                    status = 413
                    return self._reply(status, {"error": "payload too large"}, path)
                raw = self.rfile.read(length) if length else b"{}"
                payload = json.loads(raw.decode("utf-8") or "{}")
                item = store.create_item(str(payload.get("title", "")))
                metrics.set_db_state(True, store.read_only)
                status = 201
                return self._reply(status, item, path)
            except ValueError as exc:
                status = 400
                return self._reply(status, {"error": str(exc)}, path)
            except Exception as exc:
                metrics.set_db_state(False, store.read_only)
                status = 503
                return self._reply(status, {"error": f"database unavailable: {type(exc).__name__}"}, path)
            finally:
                metrics.observe("POST", path, status, time.monotonic() - started)

    return AppHandler


def make_metrics_handler(store: WorkloadStore, metrics: AppMetrics):
    class MetricsHandler(BaseHTTPRequestHandler):
        def log_message(self, fmt, *args):
            log.debug(fmt, *args)

        def do_GET(self):
            if urlsplit(self.path).path != "/metrics":
                self.send_response(404)
                self.end_headers()
                return
            try:
                ok, lag, _ = store.check_health()
                metrics.set_db_state(ok, store.read_only, lag)
            except Exception:
                metrics.set_db_state(False, store.read_only)
            body = metrics.render().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    return MetricsHandler


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(asctime)s %(levelname)s %(message)s")
    dsn = os.environ["APP_DB_DSN"]
    read_only = os.environ.get("APP_READ_ONLY", "0").lower() in ("1", "true", "yes")
    app_bind = os.environ.get("APP_BIND", "0.0.0.0")
    app_port = int(os.environ.get("APP_PORT", "9898"))
    metrics_bind = os.environ.get("METRICS_BIND", "0.0.0.0")
    metrics_port = int(os.environ.get("METRICS_PORT", "9797"))

    store = WorkloadStore(dsn, read_only=read_only)
    metrics = AppMetrics()
    metrics.set_db_state(False, read_only)

    for attempt in range(15):
        try:
            store.ensure_schema()
            ok, lag, _ = store.check_health()
            metrics.set_db_state(ok, read_only, lag)
            break
        except Exception as exc:
            log.warning("chờ PostgreSQL (%d/15): %s", attempt + 1, exc)
            time.sleep(2)

    metrics_srv = ThreadingHTTPServer((metrics_bind, metrics_port), make_metrics_handler(store, metrics))
    threading.Thread(target=metrics_srv.serve_forever, daemon=True, name="metrics-http").start()
    log.info("moni-app metrics trên %s:%d, api trên %s:%d (read_only=%s)",
             metrics_bind, metrics_port, app_bind, app_port, read_only)
    app_srv = ThreadingHTTPServer((app_bind, app_port), make_app_handler(store, metrics))
    try:
        app_srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        app_srv.shutdown()
        metrics_srv.shutdown()


if __name__ == "__main__":
    main()
