"""Tests for the Cloud Sentinel (CLD-02). Run: python -m unittest discover -s sentinel/tests -v"""

import itertools
import json
import sys
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import app  # noqa: E402

# Expected rows written straight from the spec table, independently of app.classify.
# Pattern order: am-tailscale, am-public, engine-tailscale, engine-public, vm2; '*' = any.
TABLE = [
    (1, "11111"),
    (2, "11110"),
    (3, None),          # per-path rule, checked separately below
    (4, "1100*"),
    (5, "0101*"),
    (6, "10101"),
    (7, "00001"),
    (8, "00000"),
]


def matches(pattern: str, code: str) -> bool:
    return all(p in ("*", c) for p, c in zip(pattern, code))


def row3(code: str) -> bool:
    # "am = ✗ but engine = ✓ on the same path"
    return (code[0] == "0" and code[2] == "1") or (code[1] == "0" and code[3] == "1")


def expected_row(code: str) -> int:
    for row, pattern in TABLE:
        if row == 3:
            if row3(code):
                return 3
        elif matches(pattern, code):
            return row
    return 9


def bits_from(code: str) -> dict:
    return {name: c == "1" for name, c in zip(app.BITS, code)}


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t

    def __call__(self):
        return self.t


class RecordingNotifier:
    def __init__(self):
        self.sent = []

    def send(self, text):
        self.sent.append(text)


class ClassifyTests(unittest.TestCase):
    def test_all_32_combinations(self):
        for combo in itertools.product("01", repeat=5):
            code = "".join(combo)
            with self.subTest(code=code):
                self.assertEqual(app.classify(bits_from(code)), expected_row(code))

    def test_row_counts(self):
        counts = {}
        for combo in itertools.product("01", repeat=5):
            row = app.classify(bits_from("".join(combo)))
            counts[row] = counts.get(row, 0) + 1
        self.assertEqual(counts, {1: 1, 2: 1, 3: 14, 4: 2, 5: 2, 6: 1, 7: 1, 8: 1, 9: 9})

    def test_row6_needs_vm2_alive(self):
        self.assertEqual(app.classify(bits_from("10100")), 9)

    def test_code_order(self):
        self.assertEqual(app.code_of(bits_from("10110")), "10110")


class StateTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.state = app.State(clock=self.clock)

    def beat_all(self, stages=("am", "engine"), paths=("tailscale", "public")):
        for s in stages:
            for p in paths:
                self.state.beat(s, p)
        self.state.probe_result(True)

    def test_startup_grace(self):
        self.assertEqual(self.state.decide().row, 1)
        self.clock.t += 179
        # heartbeats still inside their grace; no probe has run yet so VM2 may read
        # as dead (row 2), which is silent too: nothing fires before the first beat
        self.assertIn(self.state.decide().row, app.OK_ROWS)

    def test_timeout_boundary(self):
        self.beat_all()
        self.clock.t += 180
        self.assertTrue(self.state.bits()["am-public"])
        self.clock.t += 1
        self.assertFalse(self.state.bits()["am-public"])

    def test_vm2_probe_timeout(self):
        self.beat_all()
        self.clock.t += 60
        self.beat_all(stages=("am", "engine"))  # heartbeats keep coming...
        self.state.last_probe_ok = self.clock.t - 91  # ...but VM2 probe failed for 91 s
        self.assertEqual(self.state.decide().row, 2)

    def test_row4_hold(self):
        self.beat_all()
        self.clock.t += 181           # engine beats stop, AM keeps beating
        self.beat_all(stages=("am",))
        d = self.state.decide()
        self.assertEqual((d.raw_row, d.row, d.pending), (4, 1, True))
        self.clock.t += 299
        self.beat_all(stages=("am",))
        self.assertEqual(self.state.decide().row, 1)
        self.clock.t += 1
        self.beat_all(stages=("am",))
        self.assertEqual(self.state.decide().row, 4)

    def test_row4_hold_resets(self):
        self.beat_all()
        self.clock.t += 181
        self.beat_all(stages=("am",))
        self.state.decide()
        self.beat_all()               # engine is back
        self.assertEqual(self.state.decide().row, 1)
        self.assertIsNone(self.state.row4_since)

    def test_vpn_cut_is_row5(self):
        self.beat_all()
        self.clock.t += 181
        self.beat_all(paths=("public",))
        self.assertEqual(self.state.decide().row, 5)


class SentinelTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.state = app.State(clock=self.clock)
        self.notifier = RecordingNotifier()
        self.sentinel = app.Sentinel(self.state, self.notifier, {"cloud-workload": lambda: True})

    def test_one_message_per_transition(self):
        self.sentinel.tick()
        self.assertEqual(self.notifier.sent, [])
        self.clock.t += 181                       # everything silent, probe stale too
        self.state.last_probe_ok = self.clock.t   # but VM2 alive -> row 7
        for _ in range(3):
            self.sentinel.tick()
        self.assertEqual(len(self.notifier.sent), 1)
        self.assertIn("dòng 7", self.notifier.sent[0])
        self.assertIn("CRITICAL", self.notifier.sent[0])
        for s in app.STAGES:
            for p in app.PATHS:
                self.state.beat(s, p)
        self.sentinel.tick()
        self.assertEqual(len(self.notifier.sent), 2)
        self.assertIn("RESOLVED", self.notifier.sent[1])

    def test_row1_to_row2_is_silent(self):
        self.sentinel.tick()
        self.state.last_probe_ok = self.clock.t - 1000
        self.sentinel.tick()
        self.assertEqual(self.sentinel.current, 2)
        self.assertEqual(self.notifier.sent, [])

    def test_unclassified_carries_code(self):
        self.clock.t += 181
        self.state.beat("engine", "tailscale")   # only engine-tailscale alive, vm2 dead
        self.state.last_probe_ok = 0
        # engine ✓ with am ✗ on tailscale -> row 3, not 9
        self.assertEqual(self.sentinel.tick().row, 3)

    def test_true_row9_unclassified_message_carries_5bit_code(self):
        self.clock.t += 181
        self.state.beat("am", "tailscale")
        self.state.beat("engine", "tailscale")
        self.state.last_probe_ok = 0              # 10100 -> row 9
        decision = self.sentinel.tick()
        self.assertEqual((decision.row, decision.code), (9, "10100"))
        self.assertIn("SentinelUnclassified", self.notifier.sent[0])
        self.assertIn("10100", self.notifier.sent[0])

    def test_status_reports_checks(self):
        sentinel = app.Sentinel(self.state, self.notifier,
                                {"cloud-workload": lambda: True, "broken": lambda: 1 / 0})
        self.assertEqual(sentinel.status(), {"cloud-workload": "up", "broken": "down"})

    def test_vpn_metrics_checks_reported_in_snapshot(self):
        sentinel = app.Sentinel(
            self.state,
            self.notifier,
            {"cloud-workload": lambda: True},
            vpn_metrics_checks={"am": lambda: True, "engine": lambda: 1 / 0},
        )
        self.assertEqual(sentinel.probe_vpn_metrics(), {"am": True, "engine": False})
        self.assertEqual(sentinel.snapshot()["vpn_metrics"], {"am": True, "engine": False})

    def test_parse_status_checks(self):
        checks = app.parse_status_checks("cloud-workload=self, web=http://127.0.0.1:1/x")
        self.assertTrue(checks["cloud-workload"]())
        self.assertFalse(checks["web"]())
        with self.assertRaises(ValueError):
            app.parse_status_checks("oops")


class HttpTests(unittest.TestCase):
    TOKEN = "s3cret-token"

    def setUp(self):
        self.clock = FakeClock()
        self.state = app.State(clock=self.clock)
        self.sentinel = app.Sentinel(self.state, RecordingNotifier(), {"cloud-workload": lambda: True})
        self.servers = {}
        for name, required in (("tailscale", False), ("public", True)):
            server = ThreadingHTTPServer(("127.0.0.1", 0),
                                         app.make_handler(self.sentinel, name, self.TOKEN, required))
            threading.Thread(target=server.serve_forever, daemon=True).start()
            self.servers[name] = server

    def tearDown(self):
        for server in self.servers.values():
            server.shutdown()
            server.server_close()

    def call(self, listener, method, path, token=None, body=b""):
        port = self.servers[listener].server_address[1]
        req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method,
                                     data=body if method == "POST" else None)
        if token is not None:
            req.add_header("Authorization", f"Bearer {token}")
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read())
        except urllib.error.HTTPError as exc:
            return exc.code, json.loads(exc.read())

    def test_public_requires_token(self):
        self.assertEqual(self.call("public", "POST", "/heartbeat?path=public&stage=am")[0], 401)
        self.assertEqual(self.call("public", "POST", "/heartbeat?path=public&stage=am", "wrong")[0], 401)
        self.assertEqual(self.call("public", "POST", "/heartbeat?path=public&stage=am", self.TOKEN)[0], 200)

    def test_tailscale_token_optional_but_checked(self):
        self.assertEqual(self.call("tailscale", "POST", "/heartbeat?path=tailscale&stage=am")[0], 200)
        self.assertEqual(self.call("tailscale", "POST", "/heartbeat?path=tailscale&stage=am", "wrong")[0], 401)

    def test_path_must_match_listener(self):
        code, body = self.call("public", "POST", "/heartbeat?path=tailscale&stage=am", self.TOKEN)
        self.assertEqual(code, 400)
        self.assertIn("public", body["error"])

    def test_bad_stage(self):
        self.assertEqual(self.call("tailscale", "POST", "/heartbeat?stage=x")[0], 400)

    def test_heartbeat_updates_listener_path(self):
        self.clock.t += 500
        self.call("public", "POST", "/heartbeat?path=public&stage=engine", self.TOKEN,
                  body=json.dumps({"alerts": []}).encode())
        bits = self.state.bits()
        self.assertTrue(bits["engine-public"])
        self.assertFalse(bits["engine-tailscale"])

    def test_status_contract_matches_sentinel_client(self):
        self.assertEqual(self.call("public", "GET", "/status")[0], 401)
        code, body = self.call("public", "GET", "/status", self.TOKEN)
        self.assertEqual((code, body), (200, {"cloud-workload": "up"}))

    def test_state_and_health(self):
        code, body = self.call("public", "GET", "/state", self.TOKEN)
        self.assertEqual(code, 200)
        self.assertEqual(body["row"], 1)
        self.assertEqual(set(body["bits"]), set(app.BITS))
        self.assertEqual(self.call("public", "GET", "/healthz")[0], 200)


if __name__ == "__main__":
    unittest.main()
