"""Unit tests for deadman.py: silence after the threshold, one message each way."""

import importlib
import os
import pathlib
import sys
import tempfile
import unittest


class DeadmanTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.mkdtemp()
        for name in ("token", "bot"):
            pathlib.Path(tmp, name).write_text("x\n", encoding="utf-8")
        os.environ.update(DEADMAN_TOKEN_FILE=f"{tmp}/token", TELEGRAM_BOT_TOKEN_FILE=f"{tmp}/bot",
                          TELEGRAM_CHAT_ID="-1", DEADMAN_SILENCE="180")
        sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
        cls.dm = importlib.import_module("deadman")

    def setUp(self):
        self.dm.state.update(last=1000.0, silent=False)

    def test_silent_only_after_threshold_and_only_once(self):
        self.assertIsNone(self.dm.check(1180.0))
        self.assertIn("Lõi giám sát im lặng", self.dm.check(1181.0))
        self.assertIsNone(self.dm.check(1300.0))

    def test_ping_after_silence_says_back_once(self):
        self.dm.check(1200.0)
        self.assertIn("đã có nhịp trở lại", self.dm.ping(1210.0))
        self.assertIsNone(self.dm.ping(1270.0))
        self.assertIsNone(self.dm.check(1300.0))

    def test_regular_pings_never_alert(self):
        for t in range(1060, 2000, 60):
            self.assertIsNone(self.dm.ping(float(t)))
            self.assertIsNone(self.dm.check(t + 30.0))

    def test_reverse_probe_distinguishes_vm1_only_from_full_lab_silence(self):
        self.assertIn("Chỉ riêng VM1", self.dm.check(1181.0, prober=lambda: True))
        self.dm.state.update(last=1000.0, silent=False)
        self.assertIn("Cả phòng lab", self.dm.check(1181.0, prober=lambda: False))


if __name__ == "__main__":
    unittest.main()
