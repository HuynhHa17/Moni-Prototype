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


if __name__ == "__main__":
    unittest.main()
