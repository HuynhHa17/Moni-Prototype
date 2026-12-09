import importlib.util
import io
from pathlib import Path
import unittest
import urllib.error

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("traffic_gen", ROOT / "monitoring/traffic-gen/traffic_gen.py")
traffic_gen = importlib.util.module_from_spec(spec)
spec.loader.exec_module(traffic_gen)


class FakeResp:
    def __init__(self, status: int = 200) -> None:
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self) -> bytes:
        return b"{}"


class TrafficGenTests(unittest.TestCase):
    def test_parse_targets_skips_placeholders_and_strips_trailing_slash(self):
        raw = "http://CHANGE_ME:8080/app, https://cloud.example.com/, http://192.0.2.21:8080/app/, https://live.duckdns.org/"
        self.assertEqual(
            traffic_gen.parse_targets(raw),
            ["http://192.0.2.21:8080/app", "https://live.duckdns.org"],
        )

    def test_send_once_dispatches_get_and_post_and_survives_errors(self):
        seen = []

        def fake_open(req, timeout=5.0):
            seen.append((req.get_method(), req.full_url))
            return FakeResp(201 if req.get_method() == "POST" else 200)

        self.assertEqual(traffic_gen.send_once("http://192.0.2.21:8080/app", rng=lambda: 0.9, urlopen=fake_open), 200)
        self.assertEqual(traffic_gen.send_once("http://192.0.2.21:8080/app", rng=lambda: 0.05, urlopen=fake_open), 201)
        self.assertEqual(seen[0], ("GET", "http://192.0.2.21:8080/app/api/items?limit=20"))
        self.assertEqual(seen[1], ("POST", "http://192.0.2.21:8080/app/api/items"))

        def fail_502(req, timeout=5.0):
            raise urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, io.BytesIO(b"err"))

        self.assertEqual(traffic_gen.send_once("http://192.0.2.21:8080/app", urlopen=fail_502), 502)
        self.assertEqual(
            traffic_gen.send_once("http://192.0.2.21:8080/app", urlopen=lambda *_a, **_k: (_ for _ in ()).throw(OSError("down"))),
            0,
        )


if __name__ == "__main__":
    unittest.main()
