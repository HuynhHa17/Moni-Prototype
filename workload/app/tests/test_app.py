"""Unit tests for workload/app/app.py (primary RW, replica RO, replication lag metrics)."""

from __future__ import annotations

import json
import sqlite3
import sys
import threading
import unittest
import urllib.error
import urllib.request
from datetime import datetime, timezone
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import app as appmod  # noqa: E402


class FakeCursor:
    def __init__(self, state: dict):
        self.state = state
        self._result = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql: str, params=()):
        q = sql.strip().upper()
        if "PG_IS_IN_RECOVERY" in q:
            self._result = (self.state["in_recovery"], self.state["lag"])
        elif "SELECT COUNT(*)" in q:
            self._result = (len(self.state["notes"]),)
        elif "SELECT ID, TITLE, CREATED_AT" in q:
            self._result = list(reversed(self.state["notes"]))[: params[0]]
        elif "INSERT INTO NOTES" in q:
            new_id = self.state["next_id"]
            self.state["next_id"] += 1
            row = (new_id, params[0], datetime(2026, 12, 9, 0, 0, tzinfo=timezone.utc))
            self.state["notes"].append(row)
            self._result = row
        elif "CREATE TABLE" in q:
            self._result = None

    def executemany(self, sql: str, seq):
        for params in seq:
            self.execute(sql, params)

    def fetchone(self):
        return self._result

    def fetchall(self):
        return self._result


class FakeConn:
    def __init__(self, state: dict):
        self.state = state

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def cursor(self):
        return FakeCursor(self.state)

    def commit(self):
        pass


class WorkloadAppTests(unittest.TestCase):
    def _start_server(self, read_only: bool, in_recovery: bool, lag: float = 0.0, db_down: bool = False):
        state = {
            "in_recovery": in_recovery,
            "lag": lag,
            "next_id": 1,
            "notes": [],
        }

        def connect_fn(*args, **kwargs):
            if db_down:
                raise OSError("connection refused")
            return FakeConn(state)

        store = appmod.WorkloadStore("postgresql://fake/db", read_only=read_only, connect_fn=connect_fn)
        if not read_only and not db_down:
            store.ensure_schema()
        metrics = appmod.AppMetrics()
        app_srv = ThreadingHTTPServer(("127.0.0.1", 0), appmod.make_app_handler(store, metrics))
        met_srv = ThreadingHTTPServer(("127.0.0.1", 0), appmod.make_metrics_handler(store, metrics))
        threading.Thread(target=app_srv.serve_forever, daemon=True).start()
        threading.Thread(target=met_srv.serve_forever, daemon=True).start()
        self.addCleanup(app_srv.server_close)
        self.addCleanup(app_srv.shutdown)
        self.addCleanup(met_srv.server_close)
        self.addCleanup(met_srv.shutdown)
        return app_srv.server_address[1], met_srv.server_address[1], state

    def _call(self, port: int, method: str, path: str, body: dict | None = None):
        data = json.dumps(body).encode("utf-8") if body is not None else None
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", data=data, method=method)
        if body is not None:
            req.add_header("Content-Type", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_primary_allows_read_and_write_and_exposes_metrics(self):
        app_port, met_port, _ = self._start_server(read_only=False, in_recovery=False)
        code, health = self._call(app_port, "GET", "/healthz")
        self.assertEqual((code, health["status"], health["mode"]), (200, "ok", "primary"))

        code, created = self._call(app_port, "POST", "/api/items", {"title": "Backup test"})
        self.assertEqual(code, 201)
        self.assertEqual(created["title"], "Backup test")

        code, info = self._call(app_port, "GET", "/api/info")
        self.assertEqual(code, 200)
        self.assertEqual(info["items_count"], 4)

        with urllib.request.urlopen(f"http://127.0.0.1:{met_port}/metrics", timeout=5) as resp:
            text = resp.read().decode("utf-8")
        self.assertIn("http_requests_total{", text)
        self.assertIn("http_request_duration_seconds_bucket{", text)
        self.assertIn("moni_app_db_up 1", text)
        self.assertIn("moni_app_read_only 0", text)
        self.assertIn("moni_app_pg_replication_lag_seconds 0.000", text)

    def test_replica_rejects_writes_with_503_and_reports_replication_lag(self):
        app_port, met_port, state = self._start_server(read_only=True, in_recovery=True, lag=1.75)
        code, health = self._call(app_port, "GET", "/healthz")
        self.assertEqual((code, health["mode"], health["replication_lag_seconds"]), (200, "read-only", 1.75))

        code, err = self._call(app_port, "POST", "/api/items", {"title": "Should fail"})
        self.assertEqual(code, 503)
        self.assertIn("read-only", err["error"])

        with urllib.request.urlopen(f"http://127.0.0.1:{met_port}/metrics", timeout=5) as resp:
            text = resp.read().decode("utf-8")
        self.assertIn("moni_app_read_only 1", text)
        self.assertIn("moni_app_pg_replication_lag_seconds 1.750", text)

    def test_db_down_returns_503_and_sets_db_up_zero(self):
        app_port, met_port, _ = self._start_server(read_only=False, in_recovery=False, db_down=True)
        code, body = self._call(app_port, "GET", "/healthz")
        self.assertEqual(code, 503)
        self.assertIn("database unavailable", body["error"])

        with urllib.request.urlopen(f"http://127.0.0.1:{met_port}/metrics", timeout=5) as resp:
            text = resp.read().decode("utf-8")
        self.assertIn("moni_app_db_up 0", text)


if __name__ == "__main__":
    unittest.main()
