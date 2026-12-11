import json
import pathlib
import sqlite3
import sys
import tempfile
import unittest

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from app import parse_payload  # noqa: E402
from storage import store  # noqa: E402

FIXTURES = pathlib.Path(__file__).parent / "fixtures"


def alerts_of(name):
    raw = (FIXTURES / name).read_bytes()
    return parse_payload(raw)


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = store.connect(str(pathlib.Path(self.tmp.name) / "test.db"))

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def episodes(self):
        return self.conn.execute(
            "SELECT fingerprint, starts_at, status, ends_at, host, alertname,"
            " first_received_at, last_received_at FROM episodes"
        ).fetchall()

    def events(self):
        return self.conn.execute(
            "SELECT status, ends_at, received_at, outcome FROM events ORDER BY id"
        ).fetchall()

    def test_firing_creates_episode(self):
        gk, alerts = alerts_of("firing.json")
        out = store.record_alerts(self.conn, gk, alerts, "2026-11-13T11:17:30.000Z")
        self.assertEqual(out, ["new"])
        ep = self.episodes()
        self.assertEqual(len(ep), 1)
        fp, starts, status, ends, host, name, first, last = ep[0]
        self.assertEqual((fp, starts, status), ("ffba5f3489ed0334", "2026-11-13T11:17:00.534Z", "firing"))
        self.assertIsNone(ends)  # chưa resolved thì không có giờ kết thúc
        self.assertEqual((host, name), ("workload-vm2", "ServiceHttpDown"))
        self.assertEqual(first, "2026-11-13T11:17:30.000Z")  # giờ nhận tách khỏi startsAt

    def test_resolved_closes_same_episode(self):
        gk, firing = alerts_of("firing.json")
        _, resolved = alerts_of("resolved.json")
        store.record_alerts(self.conn, gk, firing, "2026-11-13T11:17:30.000Z")
        out = store.record_alerts(self.conn, gk, resolved, "2026-11-13T11:45:30.000Z")
        self.assertEqual(out, ["resolve"])
        ep = self.episodes()
        self.assertEqual(len(ep), 1)  # cùng một episode, không tạo mới
        _, starts, status, ends, _, _, first, last = ep[0]
        self.assertEqual((status, ends), ("resolved", "2026-11-13T11:45:00.534Z"))
        self.assertEqual((first, last), ("2026-11-13T11:17:30.000Z", "2026-11-13T11:45:30.000Z"))
        self.assertEqual([e[3] for e in self.events()], ["new", "resolve"])

    def test_source_and_received_times_kept_apart(self):
        gk, resolved = alerts_of("resolved.json")
        store.record_alerts(self.conn, gk, resolved, "2026-11-13T11:45:30.000Z")
        ev = self.events()[0]
        self.assertEqual(ev[1], "2026-11-13T11:45:00.534Z")  # endsAt từ nguồn
        self.assertEqual(ev[2], "2026-11-13T11:45:30.000Z")  # giờ webhook nhận

    def test_rollback_when_one_alert_fails(self):
        gk, alerts = alerts_of("firing.json")
        broken = dict(alerts[0], fingerprint="deadbeef00000001", starts_at="2026-11-13T12:00:00.000Z", alertname=None)
        with self.assertRaises(sqlite3.IntegrityError):
            store.record_alerts(self.conn, gk, [alerts[0], broken])
        self.assertEqual(self.episodes(), [])  # alert đầu cũng không được ghi
        self.assertEqual(self.events(), [])

    def test_labels_stored_as_json(self):
        gk, alerts = alerts_of("firing.json")
        store.record_alerts(self.conn, gk, alerts)
        labels = json.loads(self.conn.execute("SELECT labels_json FROM episodes").fetchone()[0])
        self.assertEqual(labels["service"], "moni-proxy")


class IncidentStoreTest(unittest.TestCase):
    """ADR-05.6 tables: dag_snapshots, incidents, incident_episodes, notifications."""

    DAG = {"dag_version": "8ec2c5d7c5d5", "order": ["feed-a"], "nodes": [{"id": "feed-a"}]}

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = str(pathlib.Path(self.tmp.name) / "test.db")
        self.conn = store.connect(self.path)
        gk, alerts = alerts_of("firing.json")
        store.record_alerts(self.conn, gk, alerts, "2026-11-13T11:17:30.000Z")
        self.episode_id = self.conn.execute("SELECT id FROM episodes").fetchone()[0]

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def test_dag_snapshot_is_stored_once(self):
        self.assertEqual(store.save_dag_snapshot(self.conn, self.DAG, "2026-12-10T09:00:00.000Z"), "8ec2c5d7c5d5")
        store.save_dag_snapshot(self.conn, self.DAG, "2026-12-10T09:05:00.000Z")
        rows = self.conn.execute("SELECT dag_version, dag_json, created_at FROM dag_snapshots").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(json.loads(rows[0][1]), self.DAG)
        self.assertEqual(rows[0][2], "2026-12-10T09:00:00.000Z")

    def test_incident_needs_a_known_dag_version(self):
        with self.assertRaises(sqlite3.IntegrityError):
            store.open_incident(self.conn, "feed-a", "000000000000", "2026-12-10T09:00:00.000Z")

    def test_one_open_incident_per_root_and_update(self):
        store.save_dag_snapshot(self.conn, self.DAG)
        first = store.open_incident(self.conn, "feed-a", "8ec2c5d7c5d5", "2026-12-10T09:00:00.000Z")
        again = store.open_incident(self.conn, "feed-a", "8ec2c5d7c5d5", "2026-12-10T09:00:30.000Z")
        self.assertEqual(first, again)
        store.update_incident(self.conn, first, root_locked_at="2026-12-10T09:01:30.000Z",
                              stabilized_by_timeout=True,
                              blast_radius_json={"degraded": ["rail-a"]})
        incident = store.get_incident(self.conn, first)
        self.assertEqual(incident["root_locked_at"], "2026-12-10T09:01:30.000Z")
        self.assertTrue(incident["stabilized_by_timeout"])
        self.assertEqual(incident["blast_radius"], {"degraded": ["rail-a"]})
        with self.assertRaises(ValueError):
            store.update_incident(self.conn, first, root_cause="other")
        store.resolve_incident(self.conn, first, "2026-12-10T09:30:00.000Z")
        self.assertEqual(store.get_incident(self.conn, first)["status"], "resolved")
        newer = store.open_incident(self.conn, "feed-a", "8ec2c5d7c5d5", "2026-12-10T10:00:00.000Z")
        self.assertNotEqual(newer, first)

    def test_one_episode_belongs_to_several_incidents(self):
        store.save_dag_snapshot(self.conn, self.DAG)
        a = store.open_incident(self.conn, "feed-a", "8ec2c5d7c5d5", "2026-12-10T09:00:00.000Z")
        b = store.open_incident(self.conn, "feed-b", "8ec2c5d7c5d5", "2026-12-10T09:00:00.000Z")
        store.link_episode(self.conn, a, self.episode_id, "symptom")
        store.link_episode(self.conn, b, self.episode_id, "symptom")
        store.link_episode(self.conn, a, self.episode_id, "root")
        store.link_episode(self.conn, a, self.episode_id, "symptom")  # never downgrades root
        self.assertEqual(store.incidents_of_episode(self.conn, self.episode_id), [a, b])
        self.assertEqual(store.episodes_of_incident(self.conn, a), [(self.episode_id, "root")])
        self.assertEqual(store.episodes_of_incident(self.conn, b), [(self.episode_id, "symptom")])

    def test_notification_keeps_message_id_and_hash(self):
        store.save_dag_snapshot(self.conn, self.DAG)
        incident = store.open_incident(self.conn, "feed-a", "8ec2c5d7c5d5", "2026-12-10T09:00:00.000Z")
        self.assertIsNone(store.get_notification(self.conn, incident, "telegram"))
        store.upsert_notification(self.conn, incident, "telegram", 4711, "hash-1")
        store.upsert_notification(self.conn, incident, "telegram", 4711, "hash-2")
        self.assertEqual(store.get_notification(self.conn, incident, "telegram"), ("4711", "hash-2"))

    def test_existing_history_database_gains_the_new_tables(self):
        self.conn.close()
        legacy = str(pathlib.Path(self.tmp.name) / "legacy.db")
        raw = sqlite3.connect(legacy)
        old_schema = store.SCHEMA_SQLITE.read_text(encoding="utf-8").split("-- Correlation Engine")[0]
        raw.executescript(old_schema)
        raw.execute("PRAGMA user_version = 1")
        raw.close()
        store.init_db(legacy)
        self.conn = sqlite3.connect(legacy)
        tables = {r[0] for r in self.conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        self.assertTrue({"episodes", "events", "dag_snapshots", "incidents",
                         "incident_episodes", "notifications", "engine_meta"} <= tables)
        self.assertEqual(self.conn.execute("PRAGMA user_version").fetchone()[0], 4)

    def test_postgres_schema_declares_the_same_tables(self):
        for path in (store.SCHEMA_SQLITE, store.SCHEMA_PG):
            text = path.read_text(encoding="utf-8")
            for table in ("dag_snapshots", "incidents", "incident_episodes", "notifications"):
                self.assertIn(f"CREATE TABLE IF NOT EXISTS {table} (", text, f"{path.name}: {table}")
        self.assertIn("PRIMARY KEY (incident_id, channel)", store.SCHEMA_PG.read_text(encoding="utf-8"))


class IncidentsLabeledViewTest(unittest.TestCase):
    """E1: incidents_labeled marks test incidents from test_windows (Engine never writes it)."""

    START = "2026-12-10T09:00:00.000Z"

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.conn = store.connect(str(pathlib.Path(self.tmp.name) / "test.db"))
        self.version = store.save_dag_snapshot(self.conn, {"dag_version": "v1", "order": [], "nodes": []})

    def tearDown(self):
        self.conn.close()
        self.tmp.cleanup()

    def window(self, ended_at):
        self.conn.execute("INSERT INTO test_windows (run_id, scenario, trial, started_at, ended_at)"
                          " VALUES ('run-1', 'db-down', 1, ?, ?)", (self.START, ended_at))

    def label(self, t0):
        inc = store.open_incident(self.conn, f"node-{t0}", self.version, t0)  # one root per case
        return self.conn.execute("SELECT is_test, test_run_id FROM incidents_labeled WHERE id = ?",
                                 (inc,)).fetchone()

    def test_inside_outside_and_edges_of_a_closed_window(self):
        self.window("2026-12-10T09:10:00.000Z")
        self.assertEqual(self.label("2026-12-10T09:05:00.000Z"), (1, "run-1"))
        self.assertEqual(self.label("2026-12-10T08:59:30.000Z"), (1, "run-1"))   # start - 30 s
        self.assertEqual(self.label("2026-12-10T08:59:29.000Z"), (0, None))
        self.assertEqual(self.label("2026-12-10T09:25:00.000Z"), (1, "run-1"))   # end + 900 s
        self.assertEqual(self.label("2026-12-10T09:25:01.000Z"), (0, None))

    def test_open_window_counts_until_two_hours_after_start(self):
        self.window(None)
        self.assertEqual(self.label("2026-12-10T11:15:00.000Z"), (1, "run-1"))   # +2 h + 900 s
        self.assertEqual(self.label("2026-12-10T11:15:01.000Z"), (0, None))

    def test_postgres_view_uses_the_same_bounds(self):
        pg = store.SCHEMA_PG.read_text(encoding="utf-8")
        self.assertIn("CREATE VIEW incidents_labeled", pg)
        self.assertIn("started_at - INTERVAL '30 seconds' AS lo", pg)
        self.assertIn("COALESCE(ended_at, started_at + INTERVAL '2 hours') + INTERVAL '900 seconds' AS hi", pg)


if __name__ == "__main__":
    unittest.main()
