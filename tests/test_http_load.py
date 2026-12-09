import argparse
import importlib.util
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
import threading
import unittest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("http_load", ROOT / "src/tools/http_load.py")
load = importlib.util.module_from_spec(spec)
spec.loader.exec_module(load)


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        code = 500 if self.path == "/fail" else 200
        self.send_response(code)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass


class HttpLoadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()

    def test_counts_success_and_error_status(self):
        ok, _ = load.run(f"{self.base}/ok", 3, 20, 2)
        fail, latencies = load.run(f"{self.base}/fail", 2, 20, 2)
        self.assertEqual(ok, {"200": 3})
        self.assertEqual(fail, {"500": 2})
        self.assertEqual(len(latencies), 2)

    def test_limits_are_enforced(self):
        for func, raw in ((load.bounded_int, "0"), (load.bounded_int, "2001"),
                          (load.bounded_rate, "0"), (load.bounded_rate, "21"),
                          (load.http_url, "ftp://x")):
            with self.subTest(raw=raw), self.assertRaises(argparse.ArgumentTypeError):
                func(raw)


if __name__ == "__main__":
    unittest.main()
