"""L19: the brief asks for false-alarm guidance, no production credentials and a bounded scope."""

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
ALERTS = (ROOT / "docs/alerts.md").read_text(encoding="utf-8")
SCOPE_PATH = ROOT / "docs/scope-and-security.md"


class FalseAlarmGuideTests(unittest.TestCase):
    def section(self):
        match = re.search(r"^## Phân biệt cảnh báo giả\n(.*?)(?=^## )", ALERTS, re.S | re.M)
        self.assertIsNotNone(match, "docs/alerts.md needs a '## Phân biệt cảnh báo giả' section")
        return match.group(1)

    def test_section_names_every_mechanism(self):
        text = self.section()
        for needle in ("`for:`", "UNKNOWN", "DAG", "is_test", "deadman", "Không kết luận"):
            with self.subTest(mechanism=needle):
                self.assertIn(needle, text)

    def test_section_points_to_lab_evidence(self):
        self.assertRegex(self.section(), r"#\d+", "each mechanism is backed by a real lab incident")


class ScopeAndSecurityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if not SCOPE_PATH.exists():
            raise AssertionError("docs/scope-and-security.md is missing")
        cls.text = SCOPE_PATH.read_text(encoding="utf-8")

    def test_states_what_is_never_connected(self):
        for needle in ("không kết nối", "DCIM", "IPMI", "phê duyệt", "giả lập"):
            with self.subTest(needle=needle):
                self.assertIn(needle, self.text)

    def test_lists_every_credential_with_place_and_privilege(self):
        for name in ("aws_credentials", "telegram_bot_token", "GPU_FAULT_TOKEN", "DEADMAN_TOKEN",
                     "hb-url", "POSTGRES_PASSWORD"):
            with self.subTest(credential=name):
                self.assertIn(name, self.text)
        self.assertIn("chỉ đọc", self.text)

    def test_holds_no_secret_value(self):
        self.assertNotRegex(self.text, r"\d{8,10}:[A-Za-z0-9_-]{30,}", "Telegram bot token")
        self.assertNotRegex(self.text, r"AKIA[0-9A-Z]{16}", "AWS access key")
        self.assertNotRegex(self.text, r"hc-ping\.com/[0-9a-f-]{20,}", "healthchecks ping URL")


if __name__ == "__main__":
    unittest.main()
