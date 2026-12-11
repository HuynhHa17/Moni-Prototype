"""L1/L2: a broken Telegram channel is visible (metric, rule) and not hammered."""

import io
import json
import pathlib
import sys
import unittest
import urllib.error

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from delivery import notifier as notmod  # noqa: E402
from core.clock import SimulatedClock  # noqa: E402
from test_engine_pipeline import CHAT, FakeTelegram, Rig, alert, at  # noqa: E402

MIGRATED = {"ok": False, "error_code": 400,
            "description": "Bad Request: group chat was upgraded to a supergroup chat",
            "parameters": {"migrate_to_chat_id": -1009998887776}}


def http_error(body: dict):
    def opener(request, timeout=None):
        raise urllib.error.HTTPError(request.full_url, body["error_code"], "err", {},
                                     io.BytesIO(json.dumps(body).encode()))
    return opener


class MigratingTelegram(FakeTelegram):
    """Every call fails like Telegram does after the group became a supergroup."""

    def send(self, chat_id, text, reply_to=None):
        self.calls.append(("fail-send", None, text, self.clock.now(), reply_to))
        raise notmod.TelegramChatMigrated(MIGRATED["parameters"]["migrate_to_chat_id"], MIGRATED["description"])


class ChatMigratedTests(unittest.TestCase):
    def test_l1_client_raises_chat_migrated_with_the_new_id(self):
        client = notmod.TelegramClient("123:abc", opener=http_error(MIGRATED))
        with self.assertRaises(notmod.TelegramChatMigrated) as ctx:
            client.send(CHAT, "x")
        self.assertEqual(ctx.exception.new_chat_id, -1009998887776)
        self.assertEqual(ctx.exception.reason, "chat_migrated")
        self.assertNotIn("123:abc", str(ctx.exception))

    def test_l1_migrated_chat_counts_and_logs_the_new_id_without_switching(self):
        clock = SimulatedClock(at(30))
        rig = Rig(self, clock=clock, telegram=MigratingTelegram(clock))
        with self.assertLogs(level="ERROR") as logs:
            rig.send(alert("HostDown", "fp-h", at(30), host="workload-vm2", severity="critical"))
        self.assertIn('moni_engine_telegram_errors_total{reason="chat_migrated"} 1', rig.metrics.render())
        text = "\n".join(logs.output)
        self.assertIn("-1009998887776", text)
        self.assertIn("TELEGRAM_CHAT_ID", text)
        self.assertEqual(rig.engine.notifier.chat_id, CHAT, "the operator changes the chat ID, not the Engine")


if __name__ == "__main__":
    unittest.main()
