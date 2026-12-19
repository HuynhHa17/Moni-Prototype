"""LOG-06: container and journald logs now leave the host (Loki on VM1).

No print()/logging call in the Engine, the agents (deadman, gpu-sim) or the
tools may interpolate a token, password, Authorization header or a secret URL
(Telegram bot URL, healthchecks ping URL). File paths (``*_FILE``) are fine.
"""

import pathlib
import re
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SOURCES = [p for d in ("src/engine", "src/agents", "src/tools", "src/ml") for p in sorted((ROOT / d).rglob("*.py"))
           if "tests" not in p.parts]
LOG_CALL = re.compile(r"\b(print|log(?:ger)?\.(?:debug|info|warning|error|exception|critical))\(")
SECRET_FIELD = re.compile(r"\{[^{}]*(token|passw|secret|authorization|bearer|\bBOT\b|hc_url|ping_url|dsn)[^{}]*\}",
                          re.IGNORECASE)


class LogSecretsTests(unittest.TestCase):
    def test_sources_found(self):
        self.assertTrue(any(p.name == "deadman.py" for p in SOURCES))
        self.assertTrue(any(p.name == "notifier.py" for p in SOURCES))

    def test_no_log_call_interpolates_a_secret(self):
        offenders = []
        for path in SOURCES:
            for no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
                if not LOG_CALL.search(line):
                    continue
                for m in SECRET_FIELD.finditer(line):
                    if "_FILE" in m.group(0).upper():
                        continue
                    offenders.append(f"{path.relative_to(ROOT)}:{no}: {line.strip()}")
        self.assertEqual(offenders, [])

    def test_deadman_never_logs_the_raw_telegram_exception(self):
        text = (ROOT / "src/agents/deadman.py").read_text(encoding="utf-8")
        self.assertNotIn('print(f"telegram failed: {exc}"', text)
        self.assertNotIn("hc-ping.com/", text.replace('"https://hc-ping.com/<uuid>"', ""))


if __name__ == "__main__":
    unittest.main()
