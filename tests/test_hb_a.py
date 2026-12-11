"""hb-a (VM1 -> healthchecks.io): ping only while the alert path is healthy (MON-03, L1)."""

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy/vm1-monitoring/heartbeat/moni-hb-a.sh"


def am_alert(name, state="active"):
    return {"labels": {"alertname": name}, "status": {"state": state}}


class HbATests(unittest.TestCase):
    def run_hb(self, alerts):
        bash = shutil.which("bash")
        if bash is None:
            self.skipTest("needs bash")
        body = json.dumps(alerts).encode()

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *args):
                return

        srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.server_close)
        self.addCleanup(srv.shutdown)
        tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, tmp, True)
        (tmp / "url").write_text('url = "https://hc-ping.com/00000000-0000-0000-0000-000000000000"\n', encoding="utf-8")
        marker = tmp / "pinged"
        fake_curl = tmp / "curl.sh"
        fake_curl.write_text(f'#!/usr/bin/env bash\necho "$@" > "{marker.as_posix()}"\n', encoding="utf-8", newline="\n")
        fake_curl.chmod(0o755)
        env = {
            "PATH": "/usr/bin:/bin",
            "CREDENTIALS_DIRECTORY": tmp.as_posix(),
            "AM_ALERTS_URL": f"http://127.0.0.1:{srv.server_address[1]}/api/v2/alerts",
            "HB_PYTHON": Path(sys.executable).as_posix(),
            "HB_CURL": fake_curl.as_posix(),
        }
        proc = subprocess.run([bash, SCRIPT.as_posix()], env=env, capture_output=True, text=True)
        self.stderr = proc.stderr
        return proc.returncode, marker.exists()

    def test_watchdog_active_pings(self):
        code, pinged = self.run_hb([am_alert("Watchdog")])
        self.assertEqual(code, 0, self.stderr)
        self.assertTrue(pinged)

    def test_no_watchdog_does_not_ping(self):
        _, pinged = self.run_hb([am_alert("HostDown")])
        self.assertFalse(pinged)

    def test_l1_broken_alert_path_stops_the_ping(self):
        for name in ("EngineTelegramSendFailing", "AlertmanagerNotificationFailed"):
            with self.subTest(alert=name):
                _, pinged = self.run_hb([am_alert("Watchdog"), am_alert(name)])
                self.assertFalse(pinged, f"{name} firing: healthchecks.io must report through its own bot")

    def test_l1_suppressed_alert_does_not_stop_the_ping(self):
        _, pinged = self.run_hb([am_alert("Watchdog"), am_alert("EngineTelegramSendFailing", "suppressed")])
        self.assertTrue(pinged)


if __name__ == "__main__":
    unittest.main()
