"""L16: Engine must not leave episodes stuck firing after a Prometheus restart.

Part A: incoming firing/resolved alerts match an open (firing) episode by
fingerprint regardless of startsAt.
Part B: after startup, Reconciler waits longer than max(for) + eval_interval
and then closes episodes no longer held by Alertmanager, with a close note
shown on the edited RESOLVED Telegram card.
"""

import json
import pathlib
import sys
import unittest
import urllib.error

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import app  # noqa: E402
from storage import store  # noqa: E402
from storage.reconciler import Reconciler  # noqa: E402

from tests.test_engine_pipeline import FakeResponse, Rig, alert, at  # noqa: E402

CLOSE_NOTE = "đóng do mất trạng thái sau khởi động lại"
# Must exceed max(for:) (10m = 600s) + evaluation_interval (15s).
WAIT_SECONDS = 660


def _episodes(db_path):
    conn = store.connect(db_path)
    try:
        return conn.execute(
            "SELECT id, fingerprint, starts_at, status, ends_at, annotations_json"
            " FROM episodes ORDER BY id"
        ).fetchall()
    finally:
        conn.close()


def _am_opener(active_alerts_fn):
    def opener(url, timeout=None):
        if "/api/v2/alerts" in url:
            return FakeResponse(json.dumps(active_alerts_fn()).encode("utf-8"))
        return FakeResponse(json.dumps({"status": "success", "data": {"resultType": "vector", "result": []}}).encode())
    return opener


class L16FingerprintMatchTests(unittest.TestCase):
    """L16 Part A: match incoming alerts to an open episode by fingerprint."""

    def test_1_resolved_with_different_starts_at_closes_open_episode_and_edits_card(self):
        rig = Rig(self)
        out1, code1 = rig.send(alert("ServiceHttpDown", "fp-a1", at(0), host="cloud-workload", service="public-order"))
        self.assertEqual((out1, code1), (["new"], 200))
        self.assertEqual(len(rig.tg.of("send")), 1)

        # Prometheus restarted and re-evaluated the alert with startsAt = t2 != t1, then resolved it.
        rig.clock.advance(300)
        out2, code2 = rig.send(
            alert("ServiceHttpDown", "fp-a1", at(180), status="resolved", ends=at(300),
                  host="cloud-workload", service="public-order")
        )
        self.assertEqual((out2, code2), (["resolve"], 200))

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1, "must close existing episode, not create a second one")
        self.assertEqual(eps[0][3], "resolved")
        self.assertEqual(eps[0][4], at(300))

        rig.clock.advance(5)
        rig.engine.tick()
        self.assertEqual(len(rig.tg.of("send")), 1, "must not send a second card")
        edits = rig.tg.of("edit")
        self.assertTrue(edits, "card must be edited to RESOLVED")
        self.assertIn("[RESOLVED]", edits[-1][2])
        self.assertEqual(rig.incidents()[0]["status"], "resolved")

    def test_2_refiring_with_different_starts_at_keeps_single_episode_and_single_card(self):
        rig = Rig(self)
        out1, _ = rig.send(alert("ServiceHttpDown", "fp-a2", at(0), host="cloud-workload", service="public-payment"))
        self.assertEqual(out1, ["new"])
        self.assertEqual(len(rig.tg.of("send")), 1)

        # Prometheus restarted and sent firing again with a new startsAt.
        rig.clock.advance(180)
        out2, code2 = rig.send(alert("ServiceHttpDown", "fp-a2", at(180), host="cloud-workload", service="public-payment"))
        self.assertEqual((out2, code2), (["repeat"], 200))

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1, "must stay one episode")
        self.assertEqual(eps[0][3], "firing")
        self.assertEqual(len(rig.tg.of("send")), 1, "must not send a second card")

    def test_3_firing_after_resolved_creates_new_episode(self):
        rig = Rig(self)
        rig.send(alert("ServiceHttpDown", "fp-a3", at(0), host="cloud-workload", service="public-order"))
        rig.clock.advance(60)
        rig.send(alert("ServiceHttpDown", "fp-a3", at(0), status="resolved", ends=at(60),
                       host="cloud-workload", service="public-order"))
        rig.clock.advance(120)
        out3, code3 = rig.send(alert("ServiceHttpDown", "fp-a3", at(180), host="cloud-workload", service="public-order"))
        self.assertEqual((out3, code3), (["new"], 200))

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 2, "true recurrence after resolved must create a new episode")
        self.assertEqual([e[3] for e in eps], ["resolved", "firing"])


class L16ReconcilerStaleCloseTests(unittest.TestCase):
    """L16 Part B: Reconciler closes lost-state episodes after a grace wait."""

    def test_4_reconciler_closes_missing_episode_after_wait_with_note_and_edits_card(self):
        rig = Rig(self)
        rig.send(alert("ExporterDown", "fp-b1", at(0), host="workload-vm2", service="catalog-api"))
        self.assertEqual(len(rig.tg.of("send")), 1)

        # Restart: Alertmanager no longer holds fp-b1.
        rig.clock.advance(60)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093",
            opener=_am_opener(lambda: []),
        )
        again.engine.reconciler.startup()

        # Before the wait period elapses, episode must remain open.
        again.clock.advance(60)
        again.engine.tick()
        self.assertEqual(_episodes(rig.db)[0][3], "firing", "must not close before wait period")

        # Once the wait period has elapsed, reconciler closes it with note and edits the card.
        again.clock.advance(WAIT_SECONDS)
        again.engine.tick()
        again.clock.advance(5)
        again.engine.tick()

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0][3], "resolved")
        self.assertIsNotNone(eps[0][4])
        self.assertEqual(json.loads(eps[0][5]).get("close_note"), CLOSE_NOTE)
        self.assertEqual(again.incidents()[0]["status"], "resolved")
        edits = rig.tg.of("edit")
        self.assertTrue(edits, "Telegram card must be edited to RESOLVED")
        self.assertIn("[RESOLVED]", edits[-1][2])
        self.assertIn(CLOSE_NOTE, edits[-1][2])

    def test_5_reconciler_leaves_episode_untouched_when_still_in_alertmanager(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-b2", at(0), host="srv-01", severity="critical"))
        self.assertEqual(len(rig.tg.of("send")), 1)

        # Restart: Alertmanager still holds fp-b2 (even with a newer startsAt after Prometheus restart).
        am_active = [{
            "fingerprint": "fp-b2", "startsAt": at(90),
            "labels": {"alertname": "HostDown", "host": "srv-01", "severity": "critical"},
            "annotations": {}, "status": {"state": "active"},
        }]
        rig.clock.advance(100)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093",
            opener=_am_opener(lambda: am_active),
        )
        again.engine.reconciler.startup()

        again.clock.advance(WAIT_SECONDS + 60)
        again.engine.tick()

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0][3], "firing", "episode still in Alertmanager must stay firing")
        self.assertEqual(again.incidents()[0]["status"], "open")
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_6_reconciler_pending_alert_refires_within_wait_not_closed_not_duplicated(self):
        rig = Rig(self)
        rig.send(alert("ServiceHttpDown", "fp-b3", at(0), host="cloud-workload", service="public-order"))
        self.assertEqual(len(rig.tg.of("send")), 1)

        # Restart while Prometheus has just booted: alert is still pending so Alertmanager has [].
        am_state = {"alerts": []}
        rig.clock.advance(60)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093",
            opener=_am_opener(lambda: am_state["alerts"]),
        )
        again.engine.reconciler.startup()

        # Inside the wait window: alert is still pending -> must NOT be closed.
        again.clock.advance(120)
        again.engine.tick()
        self.assertEqual(_episodes(rig.db)[0][3], "firing")

        # Pending finishes -> alert fires again with a new startsAt and appears in Alertmanager.
        am_state["alerts"] = [{
            "fingerprint": "fp-b3", "startsAt": at(180),
            "labels": {"alertname": "ServiceHttpDown", "host": "cloud-workload",
                       "service": "public-order", "severity": "warning"},
            "annotations": {}, "status": {"state": "active"},
        }]
        out, code = again.send(
            alert("ServiceHttpDown", "fp-b3", at(180), host="cloud-workload", service="public-order")
        )
        self.assertEqual((out, code), (["repeat"], 200))

        # After the wait window passes, it must stay open as 1 episode and 1 card.
        again.clock.advance(WAIT_SECONDS + 60)
        again.engine.tick()
        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1, "must not duplicate into 2 episodes")
        self.assertEqual(eps[0][3], "firing", "must not be closed after re-firing")
        self.assertEqual(again.incidents()[0]["status"], "open")
        self.assertEqual(len(rig.tg.of("send")), 1, "must not send a second card")

    def test_7_reconciler_skips_closing_when_alertmanager_unreachable(self):
        rig = Rig(self)
        rig.send(alert("ExporterDown", "fp-am-err", at(0), host="workload-vm2", service="catalog-api"))

        # Startup sees empty Alertmanager -> fp-am-err enters pending-stale wait.
        mode = {"error": None}

        def opener(url, timeout=None):
            if mode["error"] is not None:
                raise mode["error"]
            return FakeResponse(b"[]")

        rig.clock.advance(60)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093", opener=opener,
        )
        again.engine.reconciler.startup()

        # Past STALE_CLOSE_WAIT, Alertmanager fails with HTTP 503, timeout, and connection refused.
        again.clock.advance(WAIT_SECONDS + 60)
        for err in (
            urllib.error.HTTPError("http://am:9093/api/v2/alerts", 503, "Service Unavailable", {}, None),
            TimeoutError("timed out"),
            ConnectionRefusedError("connection refused"),
        ):
            mode["error"] = err
            again.engine.tick()
            self.assertEqual(_episodes(rig.db)[0][3], "firing", f"must skip round on {type(err).__name__}")
            self.assertEqual(again.incidents()[0]["status"], "open")

    def test_8_reconciler_keeps_silenced_and_inhibited_alerts_open(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-silenced", at(0), host="srv-01", severity="critical"))

        requested_urls = []
        silenced_alert = [{
            "fingerprint": "fp-silenced", "startsAt": at(0),
            "labels": {"alertname": "HostDown", "host": "srv-01", "severity": "critical"},
            "annotations": {},
            "status": {"state": "suppressed", "silencedBy": ["sil-1"], "inhibitedBy": []},
        }]

        def opener(url, timeout=None):
            requested_urls.append(url)
            return FakeResponse(json.dumps(silenced_alert).encode("utf-8"))

        rig.clock.advance(60)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093", opener=opener,
        )
        again.engine.reconciler.startup()

        self.assertTrue(requested_urls)
        self.assertIn("silenced=true", requested_urls[0])
        self.assertIn("inhibited=true", requested_urls[0])
        self.assertNotIn("silenced=false", requested_urls[0])
        self.assertNotIn("inhibited=false", requested_urls[0])

        again.clock.advance(WAIT_SECONDS + 60)
        again.engine.tick()
        self.assertEqual(_episodes(rig.db)[0][3], "firing", "silenced alert on Alertmanager must not be closed")
        self.assertEqual(again.incidents()[0]["status"], "open")

    def test_9_reconciler_closes_bypass_alert_episode_stuck_in_db(self):
        """VM1 11/12 episode 140: AlertmanagerNotificationFailed stuck firing with forced_unknown=1."""
        rig = Rig(self)
        conn = store.connect(rig.db)
        try:
            conn.execute(
                """INSERT INTO episodes (fingerprint, starts_at, alertname, host, service,
                       severity, labels_json, annotations_json, status, ends_at,
                       missing_firing, forced_unknown, first_received_at, last_received_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'firing', NULL, 0, 1, ?, ?)""",
                (
                    "14daa78136a4ef43", at(0), "AlertmanagerNotificationFailed",
                    "monitoring-vm1", None, "critical",
                    json.dumps({"alertname": "AlertmanagerNotificationFailed", "host": "monitoring-vm1"}),
                    json.dumps({"summary": "Alertmanager notification failed"}),
                    at(0), at(0),
                ),
            )
        finally:
            conn.close()

        rig.clock.advance(60)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(
            again.engine, app.normalize_alert,
            alertmanager_url="http://am:9093",
            opener=_am_opener(lambda: []),
        )
        again.engine.reconciler.startup()

        again.clock.advance(WAIT_SECONDS + 60)
        again.engine.tick()

        eps = _episodes(rig.db)
        self.assertEqual(len(eps), 1)
        self.assertEqual(eps[0][3], "resolved", "bypass episode stuck in DB must be closed by reconciler")
        self.assertIsNotNone(eps[0][4])
        self.assertEqual(json.loads(eps[0][5]).get("close_note"), CLOSE_NOTE)
        conn = store.connect(rig.db)
        try:
            forced = conn.execute("SELECT forced_unknown FROM episodes WHERE id = ?", (eps[0][0],)).fetchone()[0]
        finally:
            conn.close()
        self.assertEqual(forced, 0)

    def test_10_reconciler_runs_periodically_after_startup_without_engine_restart(self):
        """Prometheus restarts while Engine stays running: periodic check_stale must discover and close."""
        rig = Rig(self)
        am_state = {"alerts": []}
        rig.engine.reconciler = Reconciler(
            rig.engine, app.normalize_alert,
            alertmanager_url="http://am:9093",
            opener=_am_opener(lambda: am_state["alerts"]),
        )
        # Clean startup with no firing episodes.
        rig.engine.reconciler.startup()

        # Later, an alert fires while Engine is already running.
        rig.clock.advance(120)
        rig.send(alert("ExporterDown", "fp-periodic", at(150), host="workload-vm2", service="catalog-api"))
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual(_episodes(rig.db)[0][3], "firing")

        # Alert disappears from Alertmanager (e.g. Prometheus restarted) without Engine restarting.
        # Periodic reconciler tick discovers it missing and starts STALE_CLOSE_WAIT.
        rig.clock.advance(60)
        rig.engine.tick()
        self.assertEqual(_episodes(rig.db)[0][3], "firing", "must wait out STALE_CLOSE_WAIT first")

        # After STALE_CLOSE_WAIT elapses, periodic reconciler closes it and edits the Telegram card.
        rig.clock.advance(WAIT_SECONDS + 60)
        rig.engine.tick()
        rig.clock.advance(5)
        rig.engine.tick()

        eps = _episodes(rig.db)
        self.assertEqual(eps[0][3], "resolved")
        self.assertEqual(json.loads(eps[0][5]).get("close_note"), CLOSE_NOTE)
        self.assertEqual(rig.incidents()[0]["status"], "resolved")
        edits = rig.tg.of("edit")
        self.assertTrue(edits)
        self.assertIn("[RESOLVED]", edits[-1][2])
        self.assertIn(CLOSE_NOTE, edits[-1][2])


if __name__ == "__main__":
    unittest.main()
