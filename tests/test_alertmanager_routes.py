"""Alertmanager routing rendered the way compose starts it (L11, L12)."""

from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = ROOT / "deploy/vm1-monitoring/compose.yaml"
AM_YML = ROOT / "deploy/vm1-monitoring/alertmanager/alertmanager.yml"


def _start_script() -> str:
    """The alertmanager service's `command: - |` block, as the shell sees it."""
    text = COMPOSE.read_text(encoding="utf-8")
    service = text[text.index("\n  alertmanager:"):]
    service = service[:service.index("\n  webhook:")]
    block = service[service.index("command:\n      - |\n") + len("command:\n      - |\n"):]
    lines = []
    for line in block.splitlines():
        if line and not line.startswith("        "):
            break
        lines.append(line[8:])
    return "\n".join(lines).replace("$$", "$")


def render(env: dict) -> str:
    """Run the start script (without amtool/exec) on a copy of alertmanager.yml."""
    sh = shutil.which("sh")
    if sh is None:
        raise unittest.SkipTest("needs sh")
    with tempfile.TemporaryDirectory() as tmp:
        src, out = Path(tmp, "in.yml"), Path(tmp, "out.yml")
        src.write_text(AM_YML.read_text(encoding="utf-8"), encoding="utf-8")
        script = _start_script().replace("/etc/alertmanager/alertmanager.yml", src.as_posix())
        script = script.replace("/tmp/alertmanager.yml", out.as_posix())
        script = "\n".join(l for l in script.splitlines()
                           if not l.lstrip().startswith(("amtool", "exec", "--storage")))
        subprocess.run([sh, "-c", script], check=True, env={"PATH": "/usr/bin:/bin", **env})
        return out.read_text(encoding="utf-8")


def receiver(text: str, name: str) -> str:
    start = text.index(f"  - name: {name}\n")
    nxt = re.search(r"\n  - name: ", text[start + 1:])
    return text[start:start + 1 + nxt.start()] if nxt else text[start:]


class DeadmanReceiverTests(unittest.TestCase):
    def test_l11_deadman_receiver_pings_public_and_tailscale(self):
        out = render({"AM_DEADMAN_URL": "https://cloud.example.com", "AM_DEADMAN_TS_URL": "http://100.64.0.10:9097"})
        dm = receiver(out, "deadman")
        self.assertIn("url: https://cloud.example.com/ping", dm)
        self.assertIn("url: http://100.64.0.10:9097/ping", dm)
        self.assertEqual(dm.count("credentials_file: /etc/alertmanager/deadman_token"), 2)

    def test_l11_tailscale_url_is_optional(self):
        dm = receiver(render({"AM_DEADMAN_URL": "https://cloud.example.com", "AM_DEADMAN_TS_URL": ""}), "deadman")
        self.assertEqual(dm.count("url: "), 1)
        self.assertNotIn("__DEADMAN", dm)

    def test_l11_compose_and_env_example_carry_deadman_ts_url(self):
        self.assertTrue('AM_DEADMAN_TS_URL: "${DEADMAN_TS_URL:-}"' in COMPOSE.read_text(encoding="utf-8"),
                        "compose must pass DEADMAN_TS_URL to Alertmanager")
        self.assertRegex((ROOT / ".env.example").read_text(encoding="utf-8"), r"(?m)^DEADMAN_TS_URL=")


class BypassRouteTests(unittest.TestCase):
    def test_l12_notification_failed_goes_only_to_telegram_direct(self):
        """The first route matching AlertmanagerNotificationFailed is telegram-direct, without continue."""
        text = AM_YML.read_text(encoding="utf-8")
        routes = text[text.index("  routes:\n"):text.index("\nreceivers:")]
        blocks = re.split(r"\n    - matchers:\n", routes)[1:]
        first = next(b for b in blocks if re.search(r'alertname=~?"[^"]*AlertmanagerNotificationFailed', b))
        self.assertIn("receiver: telegram-direct", first)
        self.assertNotIn("continue: true", first)


if __name__ == "__main__":
    unittest.main()
