"""L28: am_sink records every notification the shadow Alertmanager (RQ2 arm B) sends,
so arm B is measured on the lab, not only simulated."""

import http.client
import json
import pathlib
import sys
import tempfile
import threading
import unittest
import urllib.request

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import am_sink  # noqa: E402


class SinkTests(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.path = pathlib.Path(self.dir.name) / "am.jsonl"
        self.server = am_sink.make_server(("127.0.0.1", 0), self.path)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.dir.cleanup()

    def post(self, body: bytes, path: str = "/oncall"):
        req = urllib.request.Request(self.url + path, data=body, method="POST",
                                     headers={"Content-Type": "application/json"})
        return urllib.request.urlopen(req, timeout=5).status

    def test_each_notification_is_one_line_with_the_time_it_arrived(self):
        payload = {"status": "firing", "alerts": [{"status": "firing", "labels": {"alertname": "HostDown"}}]}
        self.assertEqual(self.post(json.dumps(payload).encode()), 200)
        self.assertEqual(self.post(json.dumps(dict(payload, status="resolved")).encode()), 200)
        lines = [json.loads(x) for x in self.path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual([x["body"]["status"] for x in lines], ["firing", "resolved"])
        self.assertTrue(all(isinstance(x["received_at"], float) for x in lines))

    def test_health_for_the_image_healthcheck(self):
        self.assertEqual(urllib.request.urlopen(self.url + "/health", timeout=5).status, 200)

    def test_bad_or_huge_bodies_are_refused_and_not_written(self):
        with self.assertRaises(urllib.error.HTTPError) as bad:
            self.post(b"not json")
        self.assertEqual(bad.exception.code, 400)
        # The sink answers 413 from Content-Length alone, without reading the body; a
        # client still streaming a real oversize body may then hit a broken pipe, so
        # announce the size and send nothing.
        conn = http.client.HTTPConnection("127.0.0.1", self.server.server_address[1], timeout=5)
        conn.putrequest("POST", "/oncall")
        conn.putheader("Content-Type", "application/json")
        conn.putheader("Content-Length", str(am_sink.MAX_BODY + 1))
        conn.endheaders()
        self.assertEqual(conn.getresponse().status, 413)
        conn.close()
        self.assertFalse(self.path.exists())

    def test_each_line_says_which_shadow_alertmanager_sent_it(self):
        body = json.dumps({"status": "firing", "alerts": []}).encode()
        for path in ("/b1", "/b2", "/oncall"):
            self.assertEqual(self.post(body, path), 200)
        arms = [json.loads(x)["arm"] for x in self.path.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(arms, ["B1", "B2", "B1"])  # /oncall is the L28 path, which was B1


if __name__ == "__main__":
    unittest.main()
