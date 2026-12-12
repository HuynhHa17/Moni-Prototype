"""Unit tests for deadman.py: silence after threshold, auth-first body cap (SEC-04)."""

import http.client
import http.server
import importlib
import os
import pathlib
import sys
import tempfile
import threading
import unittest
from unittest import mock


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
        # L11: one timestamp per path; tests start with only the public path, as before.
        self.dm.state.update(last_ping_public=1000.0, last_ping_tailscale=1000.0, silent=False, path_stale=set())
        self.dm.TS_ENABLED = False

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

    def test_sec04_rejects_unauthenticated_and_oversized_10mb_body_without_reading(self):
        self.assertEqual(self.dm.Handler.timeout, 10)
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self.dm.Handler)
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            # 1. Wrong path -> 404 before auth or body read
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.putrequest("POST", "/wrong")
            conn.putheader("Content-Length", str(10 * 1024 * 1024))
            conn.endheaders()
            resp = conn.getresponse()
            self.assertEqual(resp.status, 404)
            conn.close()

            # 2. 10 MB Content-Length WITHOUT token -> immediate 401 without waiting for 10 MB body!
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.putrequest("POST", "/ping")
            conn.putheader("Content-Length", str(10 * 1024 * 1024))
            conn.endheaders()
            resp = conn.getresponse()
            self.assertEqual(resp.status, 401)
            conn.close()

            # 3. 10 MB Content-Length WITH valid token -> immediate 413 without reading 10 MB body!
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.putrequest("POST", "/ping")
            conn.putheader("Authorization", "Bearer x")
            conn.putheader("Content-Length", str(10 * 1024 * 1024))
            conn.endheaders()
            resp = conn.getresponse()
            self.assertEqual(resp.status, 413)
            conn.close()

            # 4. Valid authenticated ping (e.g. ~8 KiB Watchdog payload <= 16 KiB) -> 200 and updates last timestamp
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("POST", "/ping", body=b'{"status":"firing","pad":"' + b"x" * 8000 + b'"}', headers={"Authorization": "Bearer x"})
            resp = conn.getresponse()
            self.assertEqual(resp.status, 200)
            conn.close()
            self.assertGreater(self.dm.state["last_ping_public"], 1000.0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_l11_only_public_path_stale_warns_once_and_is_not_lab_silence(self):
        self.dm.TS_ENABLED = True
        self.dm.ping(1170.0, channel="tailscale")
        msg = self.dm.check(1181.0, prober=lambda: False)
        self.assertIsNotNone(msg)
        self.assertIn("đường public", msg)
        self.assertIn("Tailscale vẫn có", msg)
        self.assertNotIn("Cả phòng lab", msg)
        self.assertNotIn("Lõi giám sát im lặng", msg)
        self.dm.ping(1230.0, channel="tailscale")
        self.assertIsNone(self.dm.check(1240.0, prober=lambda: False), "one message per transition")
        self.assertFalse(self.dm.state["silent"])

    def test_l11_only_tailscale_path_stale_warns_for_tailscale(self):
        self.dm.TS_ENABLED = True
        self.dm.ping(1170.0, channel="public")
        msg = self.dm.check(1181.0, prober=lambda: False)
        self.assertIn("đường Tailscale", msg)
        self.assertNotIn("Cả phòng lab", msg)

    def test_l11_both_paths_stale_is_lab_silence(self):
        self.dm.TS_ENABLED = True
        self.assertIn("Cả phòng lab", self.dm.check(1181.0, prober=lambda: False))
        self.assertTrue(self.dm.state["silent"])

    def test_l11_tailscale_listener_needs_the_same_bearer_token(self):
        srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), self.dm.make_handler("tailscale"))
        port = srv.server_address[1]
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("POST", "/ping", body=b"{}")
            self.assertEqual(conn.getresponse().status, 401)
            conn.close()
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.putrequest("POST", "/ping")
            conn.putheader("Authorization", "Bearer x")
            conn.putheader("Content-Length", str(10 * 1024 * 1024))
            conn.endheaders()
            self.assertEqual(conn.getresponse().status, 413)
            conn.close()
            conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            conn.request("POST", "/ping", body=b"{}", headers={"Authorization": "Bearer x"})
            self.assertEqual(conn.getresponse().status, 200)
            conn.close()
            self.assertGreater(self.dm.state["last_ping_tailscale"], 1000.0)
            self.assertEqual(self.dm.state["last_ping_public"], 1000.0)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_mon03_hb_b_path_follows_systemd_credentials_directory(self):
        with mock.patch.dict(os.environ, {"CREDENTIALS_DIRECTORY": "/x"}):
            self.assertEqual(self.dm._default_hc_url_file(), os.path.join("/x", "hb-b"))
        with mock.patch.dict(os.environ, {"CREDENTIALS_DIRECTORY": ""}):
            self.assertEqual(self.dm._default_hc_url_file(), "")

    def test_mon03_external_heartbeat_sends_zero_body_head_from_0600_credential_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            bare_file = pathlib.Path(tmp) / "hb_bare"
            bare_file.write_text("https://hc-ping.com/00000000-0000-0000-0000-000000000000\n", encoding="utf-8")
            curl_file = pathlib.Path(tmp) / "hb_curl"
            curl_file.write_text('# comment\nurl = "https://hc-ping.com/11111111-1111-1111-1111-111111111111"\n', encoding="utf-8")

            self.assertEqual(
                self.dm.load_secret_url(str(bare_file)),
                "https://hc-ping.com/00000000-0000-0000-0000-000000000000",
            )
            self.assertEqual(
                self.dm.load_secret_url(str(curl_file)),
                "https://hc-ping.com/11111111-1111-1111-1111-111111111111",
            )

            captured = []

            class FakeResp:
                status = 200

                def __enter__(self):
                    return self

                def __exit__(self, *args):
                    return False

            def fake_opener(req, timeout=10):
                captured.append((req.get_method(), req.full_url, req.data, dict(req.header_items())))
                return FakeResp()

            ok = self.dm.ping_external_heartbeat(self.dm.load_secret_url(str(curl_file)), opener=fake_opener)
            self.assertTrue(ok)
            self.assertEqual(len(captured), 1)
            method, url, data, headers = captured[0]
            self.assertEqual(method, "HEAD")
            self.assertIsNone(data, "Heartbeat MUST NOT send any POST body or internal labels")
            self.assertEqual(url, "https://hc-ping.com/11111111-1111-1111-1111-111111111111")
            self.assertEqual(headers.get("User-agent"), "hb-b/1.0")


class ProbeTcpTests(unittest.TestCase):
    """L18: lab 12/12, DEADMAN_PROBE_URL still named shop-api's :8080/health (deleted in
    CLEAN-1), so every silence of VM1 was reported as the whole lab. The probe is now a
    TCP connect to a port VM2 already opens over Tailscale (SSH 22): nothing new exposed."""

    @classmethod
    def setUpClass(cls):
        cls.dm = DeadmanTests.dm if hasattr(DeadmanTests, "dm") else None
        if cls.dm is None:
            DeadmanTests.setUpClass()
            cls.dm = DeadmanTests.dm

    def test_open_port_means_vm2_alive(self):
        import socket
        server = socket.socket()
        server.bind(("127.0.0.1", 0))
        server.listen(1)
        try:
            self.assertIs(self.dm.probe_vm2(f"127.0.0.1:{server.getsockname()[1]}"), True)
        finally:
            server.close()

    def test_closed_port_means_vm2_silent(self):
        import socket
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        self.assertIs(self.dm.probe_vm2(f"127.0.0.1:{port}"), False)

    def test_no_or_bad_address_means_unknown(self):
        self.assertIsNone(self.dm.probe_vm2(""))
        self.assertIsNone(self.dm.probe_vm2("http://100.64.0.2:8080/health"))

    def test_example_env_uses_tcp_probe_not_url(self):
        example = pathlib.Path(__file__).resolve().parents[3] / "deploy/ec2-cloud/deadman.env.example"
        text = example.read_text(encoding="utf-8")
        self.assertIn("DEADMAN_PROBE_TCP=", text)
        self.assertNotIn("DEADMAN_PROBE_URL", text)


if __name__ == "__main__":
    unittest.main()
