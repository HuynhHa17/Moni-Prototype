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


class RefusingTelegram(FakeTelegram):
    """Telegram answers every call with a permanent 4xx (bad chat, bot kicked...)."""

    def __init__(self, clock, code=400):
        super().__init__(clock)
        self.code = code
        self.attempts = 0
        self.refusing = True

    def send(self, chat_id, text, reply_to=None):
        self.attempts += 1
        if self.refusing:
            raise notmod.TelegramError(f"sendMessage: {self.code} Bad Request: chat not found", code=self.code)
        return super().send(chat_id, text, reply_to)


class BackoffTests(unittest.TestCase):
    """L2: lab 11/12 #48, 45 failed sends in 4 minutes (one every 5 s)."""

    def rig(self, code=400):
        clock = SimulatedClock(at(30))
        rig = Rig(self, clock=clock, telegram=RefusingTelegram(clock, code))
        rig.send(alert("HostDown", "fp-h", at(30), host="workload-vm2", severity="critical"))
        return rig

    def test_l2_permanent_4xx_backs_off(self):
        for code in (400, 401, 403):
            with self.subTest(code=code):
                rig = self.rig(code)
                for _ in range(10):
                    rig.clock.advance(5)
                    rig.engine.tick()
                self.assertLessEqual(rig.tg.attempts, 5)

    def test_l2_backoff_is_capped_at_300s_and_cleared_by_a_success(self):
        rig = self.rig()
        for _ in range(240):  # 20 minutes of ticks every 5 s
            rig.clock.advance(5)
            rig.engine.tick()
        attempts = rig.tg.attempts
        self.assertGreaterEqual(attempts, 6, "keeps retrying, at least every 300 s")
        rig.tg.refusing = False
        for _ in range(60):
            rig.clock.advance(5)
            rig.engine.tick()
        self.assertEqual(len(rig.tg.of("send")), 1, "the card goes out once Telegram accepts it")

    def test_l2_429_waits_retry_after(self):
        clock = SimulatedClock(at(30))

        class Timed(FakeTelegram):
            def send(self, chat_id, text, reply_to=None):
                self.tries = getattr(self, "tries", []) + [self.clock.now()]
                return super().send(chat_id, text, reply_to)

        tg = Timed(clock, fail_429=[60] * 8)
        rig = Rig(self, clock=clock, telegram=tg)
        rig.send(alert("HostDown", "fp-h", at(30), host="workload-vm2", severity="critical"))
        for _ in range(40):
            rig.clock.advance(5)
            rig.engine.tick()
        gaps = [b - a for a, b in zip(tg.tries, tg.tries[1:])]
        self.assertTrue(gaps)
        self.assertGreaterEqual(min(gaps), 60, "never retried before retry_after")
        self.assertEqual(len(tg.of("send")), 1)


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


class NetworkErrorTests(unittest.TestCase):
    """L15: lab 11/12 21:30, 5 Timeout/URLError in 20 s right after VM1 restarted.

    A network error is labelled ``network`` so the rule can tell it from a refusal,
    and it is retried at the next round without backoff."""

    def test_l15_client_labels_url_and_timeout_errors_network(self):
        for exc in (urllib.error.URLError("no route"), TimeoutError("timed out")):
            def opener(request, timeout=None, exc=exc):
                raise exc
            client = notmod.TelegramClient("123:abc", opener=opener)
            with self.assertRaises(notmod.TelegramError) as ctx:
                client.send(CHAT, "x")
            self.assertEqual(ctx.exception.reason, "network")
            self.assertIsNone(ctx.exception.code)
            self.assertNotIn("123:abc", str(ctx.exception))

    def test_l15_every_reason_is_exported_from_zero(self):
        # increase() needs a 0 sample before the first error, or the first one is lost.
        rendered = Rig(self).metrics.render()
        for reason in ("chat_migrated", "network", "other", "rate_limited"):
            self.assertIn(f'moni_engine_telegram_errors_total{{reason="{reason}"}} 0', rendered)


if __name__ == "__main__":
    unittest.main()
