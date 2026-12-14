"""C1: every Telegram sendMessage/editMessageText call leaves one notification_log row."""
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core.clock import SimulatedClock  # noqa: E402
from delivery.notifier import Notifier, TelegramError, text_hash  # noqa: E402
from storage import store  # noqa: E402

T0 = "2026-12-10T09:00:00.000Z"
CHAT = "-100123"


class FakeTelegram:
    real = True

    def __init__(self):
        self.next_id = 100
        self.fail = 0

    def send(self, chat_id, text, reply_to=None):
        if self.fail:
            self.fail -= 1
            raise TelegramError("sendMessage: 403 Forbidden: bot was kicked from the group chat")
        self.next_id += 1
        return str(self.next_id)

    def edit(self, chat_id, message_id, text):
        if self.fail:
            self.fail -= 1
            raise TelegramError("editMessageText: 400 Bad Request")


class NotificationLogTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.db = str(pathlib.Path(tmp.name) / "n.db")
        self.conn = store.connect(self.db)
        self.addCleanup(self.conn.close)
        version = store.save_dag_snapshot(self.conn, {"dag_version": "v1", "order": [], "nodes": []})
        self.incident = store.open_incident(self.conn, "workload-db", version, T0)
        self.clock = SimulatedClock(T0)
        self.tg = FakeTelegram()
        self.notifier = Notifier(self.tg, CHAT, self.clock)

    def rows(self):
        return self.conn.execute(
            "SELECT incident_id, channel, action, ok, error, sent_at, text_hash"
            " FROM notification_log ORDER BY id").fetchall()

    def test_new_card_writes_one_send_row(self):
        self.assertEqual(self.notifier.publish(self.conn, self.incident, "v1"), "sent")
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        incident_id, channel, action, ok, error, sent_at, digest = rows[0]
        self.assertEqual((incident_id, channel, action, ok, error), (self.incident, "telegram", "send", 1, None))
        self.assertEqual(sent_at, T0)
        self.assertEqual(digest, text_hash("v1"))

    def test_edit_writes_one_edit_row(self):
        self.notifier.publish(self.conn, self.incident, "v1")
        self.clock.advance(10)
        self.notifier.publish(self.conn, self.incident, "v2")
        self.assertEqual(self.notifier.flush(lambda: store.connect(self.db), force=True), 1)
        actions = [(r[2], r[3], r[6]) for r in self.rows()]
        self.assertEqual(actions, [("send", 1, text_hash("v1")), ("edit", 1, text_hash("v2"))])

    def test_telegram_error_is_logged_with_ok_false(self):
        self.tg.fail = 1
        with self.assertRaises(TelegramError):
            self.notifier.publish(self.conn, self.incident, "v1")
        rows = self.rows()
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0][2], rows[0][3]), ("send", 0))
        self.assertIn("TelegramError", rows[0][4])
        self.assertNotIn("v1", rows[0][4])

    def test_database_error_while_logging_does_not_block_the_card(self):
        with mock.patch.object(store, "insert_notification_log", side_effect=RuntimeError("db down")):
            self.assertEqual(self.notifier.publish(self.conn, self.incident, "v1"), "sent")
        self.assertEqual(self.rows(), [])
        self.assertEqual(store.get_card_state(self.conn, self.incident, "telegram")["message_id"], "101")
        # The remembered row is written once the database works again, exactly once.
        self.notifier.save_send_log(self.conn)
        self.notifier.save_send_log(self.conn)
        self.assertEqual([(r[2], r[3]) for r in self.rows()], [("send", 1)])


class LedgerTests(NotificationLogTests):
    """L31 · E0 (docs/rq2-protocol.md §5, §7): each row also says what the card claimed when
    it was sent (root, whether the root was locked, severity), what kind of message it was,
    and whether the phone rang. "First message right root" and ring counts come from here."""

    def ledger(self):
        return self.conn.execute(
            "SELECT action, kind, ring, root_cause, root_locked, severity, body"
            " FROM notification_log ORDER BY id").fetchall()

    def test_first_card_records_the_root_it_showed(self):
        self.notifier.publish(self.conn, self.incident, "card v1", "warning",
                              root="cloud-workload", root_locked=False)
        self.assertEqual(self.ledger(), [("send", "card", 1, "cloud-workload", 0, "warning", "card v1")])

    def test_edit_after_relocation_records_the_new_root_and_does_not_ring(self):
        self.notifier.publish(self.conn, self.incident, "v1", root="cloud-workload", root_locked=False)
        self.clock.advance(5)
        self.notifier.publish(self.conn, self.incident, "v2", root="vpn-tunnel", root_locked=True)
        self.notifier.flush(lambda: store.connect(self.db), force=True)
        rows = self.ledger()
        self.assertEqual([(r[0], r[1], r[2], r[3], r[4]) for r in rows],
                         [("send", "card", 1, "cloud-workload", 0), ("edit", "edit", 0, "vpn-tunnel", 1)])

    def test_severity_rise_reply_rings(self):
        self.notifier.publish(self.conn, self.incident, "v1", "warning", root="workload-db", root_locked=True)
        self.notifier.publish(self.conn, self.incident, "v2", "critical", root="workload-db", root_locked=True)
        kinds = [(r[1], r[2], r[5]) for r in self.ledger()]
        self.assertEqual(kinds[:2], [("card", 1, "warning"), ("reply", 1, "critical")])

    def test_reopen_announcement_rings(self):
        self.notifier.publish(self.conn, self.incident, "v1", root="workload-db", root_locked=True)
        self.notifier.announce(self.conn, self.incident, "mở lại", root="workload-db", root_locked=True)
        self.assertEqual([(r[1], r[2]) for r in self.ledger()], [("card", 1), ("reply", 1)])

    def test_deferred_new_card_is_recorded_with_its_root(self):
        sends = []
        self.notifier.publish(self.conn, self.incident, "v1", root="gpu-0", root_locked=False, deferred_sends=sends)
        self.notifier.deliver_deferred(sends, lambda: store.connect(self.db))
        self.assertEqual([(r[1], r[2], r[3]) for r in self.ledger()], [("card", 1, "gpu-0")])

    def test_old_callers_without_root_still_work(self):
        self.notifier.publish(self.conn, self.incident, "v1")
        self.assertEqual([(r[1], r[2], r[3]) for r in self.ledger()], [("card", 1, None)])


class LedgerMigrationTests(unittest.TestCase):
    def test_an_old_sqlite_database_gets_the_new_columns(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as tmp:
            db = str(pathlib.Path(tmp) / "old.db")
            raw = sqlite3.connect(db)
            raw.execute("CREATE TABLE notification_log (id INTEGER PRIMARY KEY AUTOINCREMENT, incident_id INTEGER,"
                        " channel TEXT NOT NULL, action TEXT NOT NULL, ok INTEGER NOT NULL, error TEXT,"
                        " sent_at TEXT NOT NULL, text_hash TEXT)")
            raw.commit()
            raw.close()
            conn = store.connect(db)
            cols = {r[1] for r in conn.execute("PRAGMA table_info(notification_log)")}
            conn.close()
            self.assertTrue({"kind", "ring", "root_cause", "root_locked", "severity", "body"} <= cols)

    def test_postgres_schema_adds_the_same_columns(self):
        sql = (pathlib.Path(__file__).resolve().parents[1] / "sql/schema_pg.sql").read_text(encoding="utf-8")
        for col in ("kind", "ring", "root_cause", "root_locked", "severity", "body"):
            self.assertIn(f"ALTER TABLE notification_log ADD COLUMN IF NOT EXISTS {col} ", sql)


if __name__ == "__main__":
    unittest.main()
