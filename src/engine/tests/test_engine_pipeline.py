"""PR 2b: the whole Engine pipeline with a SimulatedClock.

1. Ingest -> 2. Correlator & Blast Radius -> 3. TTL -> 4. Notifier,
the watermark beside it, HTTP 500 on database errors (CLN-02), the
Reconciler and Telegram rate limits (spec v12, section 3).
"""

import io
import json
import logging
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import app  # noqa: E402
from core import dag as dagmod  # noqa: E402
from core.clock import SimulatedClock, format_time, parse_time  # noqa: E402
from delivery.notifier import (  # noqa: E402
    LogOnlyTelegram, Notifier, RateLimitedTelegram, TelegramError, TelegramRetryAfter, TokenBucket,
)
from storage import store  # noqa: E402
from storage.reconciler import Reconciler  # noqa: E402

T0 = "2026-12-10T09:00:00.000Z"
CHAT = "-100123"


def at(seconds: float) -> str:
    return format_time(parse_time(T0) + seconds)


def topology():
    return dagmod.load_topology({"nodes": [
        {"id": "ups-a", "kind": "ups"},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"]},
        {"id": "dc01-srv01", "kind": "server", "depends_on": ["pdu-a"]},
    ]})


def with_ttl(item, seconds):
    """CLN-04: the buffering alert carries its reserve in annotation ttl_seconds."""
    return item | {"annotations": {**item["annotations"], "ttl_seconds": str(seconds)}}


def alert(name, fingerprint, starts, status="firing", severity="warning", ends=None, **labels):
    labels = {"alertname": name, "severity": severity, **labels}
    return {
        "status": status, "fingerprint": fingerprint, "starts_at": starts,
        "ends_at": ends, "alertname": name, "host": labels.get("host"),
        "service": labels.get("service"), "severity": severity,
        "labels": labels, "annotations": {"summary": f"{name} test"},
    }


class FakeTelegram:
    """Records every call with the simulated time; can answer 429 first."""

    def __init__(self, clock, fail_429=(), fail_errors=0):
        self.clock = clock
        self.calls = []
        self._next = 100
        self._fail = list(fail_429)
        self.fail_errors = fail_errors  # next N calls raise TelegramError (bot blocked, network...)

    def _maybe_429(self):
        if self._fail:
            raise TelegramRetryAfter(self._fail.pop(0))
        if self.fail_errors:
            self.fail_errors -= 1
            raise TelegramError("sendMessage: 403 Forbidden: bot was kicked from the group chat")

    def send(self, chat_id, text, reply_to=None):
        self._maybe_429()
        self._next += 1
        self.calls.append(("send", str(self._next), text, self.clock.now(), reply_to))
        return str(self._next)

    def edit(self, chat_id, message_id, text):
        self._maybe_429()
        self.calls.append(("edit", str(message_id), text, self.clock.now(), None))

    def of(self, kind):
        """Calls of one kind; "send" excludes replies, "reply" is a send with reply_to."""
        if kind == "reply":
            return [c for c in self.calls if c[0] == "send" and c[4] is not None]
        if kind == "send":
            return [c for c in self.calls if c[0] == "send" and c[4] is None]
        return [c for c in self.calls if c[0] == kind]


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class Rig:
    """One Engine on a temporary SQLite database with fake outside world."""

    def __init__(self, test, dag=None, db=None, telegram=None,
                 clock=None):
        tmp = tempfile.TemporaryDirectory()
        test.addCleanup(tmp.cleanup)
        self.dir = pathlib.Path(tmp.name)
        self.db = db or str(self.dir / "history.db")
        self.clock = clock or SimulatedClock(at(30))
        self.tg = telegram or FakeTelegram(self.clock)
        limited = RateLimitedTelegram(self.tg, self.clock)
        self.metrics = app.Metrics()
        self.engine = app.Engine(
            self.db, clock=self.clock, dag=dag or topology(),
            notifier=Notifier(limited, CHAT, self.clock),
            metrics=self.metrics,
        )
        self.engine.reconciler = Reconciler(self.engine, app.normalize_alert)

    def send(self, *alerts):
        return self.engine.process("test", list(alerts))

    def incident(self, incident_id):
        conn = store.connect(self.db)
        try:
            return store.get_incident(conn, incident_id)
        finally:
            conn.close()

    def incidents(self):
        conn = store.connect(self.db)
        try:
            rows = conn.execute("SELECT id FROM incidents ORDER BY id").fetchall()
            return [store.get_incident(conn, r[0]) for r in rows]
        finally:
            conn.close()

    def links(self, incident_id):
        conn = store.connect(self.db)
        try:
            return store.episodes_of_incident(conn, incident_id)
        finally:
            conn.close()

    def notification(self, incident_id):
        conn = store.connect(self.db)
        try:
            return store.get_notification(conn, incident_id, "telegram")
        finally:
            conn.close()


def db_down(*_args, **_kwargs):
    raise store.StoreError("không kết nối được PostgreSQL: connection refused")


class PipelineOrderTests(unittest.TestCase):
    def test_four_steps_run_in_order_and_watermark_comes_after_the_notifier(self):
        rig = Rig(self)
        order = []
        for name in ("_ingest", "_correlate", "_forecast", "_notify", "_watermark"):
            original = getattr(rig.engine, name)

            def spy(*args, _name=name, _original=original, **kwargs):
                order.append(_name)
                return _original(*args, **kwargs)
            setattr(rig.engine, name, spy)
        outcomes, code = rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        self.assertEqual((outcomes, code), (["new"], 200))
        self.assertEqual(order, ["_ingest", "_correlate", "_forecast", "_notify", "_watermark"])

    def test_first_card_goes_out_with_zero_buffer(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), severity="critical", host="dc01-srv01"))
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0][3], parse_time(at(30)))  # same simulated instant: 0 s
        self.assertIn("gốc: dc01-srv01", sends[0][2])
        self.assertIn("[CRITICAL]", sends[0][2])
        incident = rig.incidents()[0]
        self.assertIsNone(incident["root_locked_at"])  # the watermark did not hold the card back
        self.assertEqual(rig.notification(incident["id"])[0], sends[0][1])


class RetroactiveRootTests(unittest.TestCase):
    def test_late_root_moves_the_same_incident_and_edits_the_same_card(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        first = rig.incidents()[0]
        message_id = rig.tg.of("send")[0][1]

        rig.clock.advance(10)
        rig.send(alert("UpsOnBattery", "fp-ups", at(0), severity="critical", node="ups-a"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1, "no second incident, the first one is re-rooted")
        moved = incidents[0]
        self.assertEqual(moved["id"], first["id"])
        self.assertEqual(moved["root_cause"], "ups-a")
        self.assertEqual(moved["t0"], T0)
        self.assertEqual(moved["blast_radius"]["impacted"], ["dc01-srv01", "pdu-a"])
        roles = dict((role, ep) for ep, role in rig.links(moved["id"]))
        self.assertEqual(set(roles), {"root", "symptom"})

        self.assertEqual(len(rig.tg.of("send")), 1, "no new message while coalescing")
        rig.clock.advance(3)
        rig.engine.tick()
        edits = rig.tg.of("edit")
        self.assertEqual(len(edits), 1)
        self.assertEqual(edits[0][1], message_id)
        self.assertIn("gốc: ups-a", edits[0][2])
        replies = rig.tg.of("reply")
        self.assertEqual(len(replies), 1, "warning -> critical rings once with a reply")
        self.assertEqual(replies[0][4], message_id)

    def test_locked_root_is_never_moved(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        first = rig.incidents()[0]
        rig.clock.advance(200)  # past T_max = 2 x 90 s of the SNMP/Redfish branch
        rig.engine.tick()
        locked = rig.incident(first["id"])
        self.assertIsNotNone(locked["root_locked_at"])
        self.assertTrue(locked["stabilized_by_timeout"])

        rig.send(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["dc01-srv01", "ups-a"])
        self.assertEqual([i["status"] for i in incidents], ["open", "open"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_relocation_is_refused_by_the_database_once_locked(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        incident = rig.incidents()[0]
        conn = store.connect(rig.db)
        try:
            store.update_incident(conn, incident["id"], root_locked_at=at(60))
            self.assertFalse(store.relocate_root(conn, incident["id"], "ups-a", T0))
        finally:
            conn.close()
        self.assertEqual(rig.incident(incident["id"])["root_cause"], "dc01-srv01")

    def test_watermark_lock_is_stored_and_shown(self):
        rig = Rig(self, dag=dagmod.load_topology({"nodes": [{"id": "web"}]}))
        rig.send(app.normalize_alert({
            "status": "firing", "fingerprint": "wd", "startsAt": at(0),
            "labels": {"alertname": "Watchdog"}}, 0))
        rig.send(alert("HttpDown", "fp-web", at(30), node="web"))
        rig.clock.advance(31)  # Prometheus alive: W = now - 30 s >= t0
        rig.engine.tick()
        incident = rig.incidents()[0]
        self.assertEqual(incident["root_locked_at"], at(61))
        self.assertEqual(incident["impact_locked_at"], at(61))
        self.assertFalse(incident["stabilized_by_timeout"])
        rig.clock.advance(3)
        rig.engine.tick()
        self.assertIn("gốc đã chốt", rig.tg.of("edit")[-1][2])


class TtlTests(unittest.TestCase):
    def test_missing_ttl_annotation_gives_question_mark_and_stays_at_risk(self):
        rig = Rig(self)
        _, code = rig.send(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"))
        self.assertEqual(code, 200)
        text = rig.tg.of("send")[0][2]
        self.assertIn("AT_RISK: dc01-srv01 (TTL = ?), pdu-a (TTL = ?)", text)
        self.assertNotIn("chạy dự phòng", text, "no ttl_seconds at all: no reserve line")

    def test_non_numeric_ttl_annotation_gives_question_mark(self):
        rig = Rig(self)
        for raw in ("", "abc", "NaN"):
            with self.subTest(raw=raw):
                rig = Rig(self)
                rig.send(with_ttl(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a",
                                        moni_state="buffering"), raw))
                text = rig.tg.of("send")[0][2]
                self.assertIn("AT_RISK: dc01-srv01 (TTL = ?), pdu-a (TTL = ?)", text)
                self.assertIn("• Dự phòng gốc: TTL = ?", text)

    def test_ttl_from_the_alert_annotation(self):
        rig = Rig(self)
        rig.send(with_ttl(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"), 750))
        text = rig.tg.of("send")[0][2]
        self.assertIn("pdu-a (TTL = 12m30s)", text)
        self.assertIn("• Dự phòng gốc: TTL = 12m30s", text)

    def test_ttl_counts_down_from_the_time_the_payload_was_received(self):
        """CLN-04: 600 s received at t, read at t+120 -> 8m00s."""
        rig = Rig(self)
        rig.send(with_ttl(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"), 600))
        self.assertIn("pdu-a (TTL = 10m00s)", rig.tg.of("send")[0][2])
        rig.clock.advance(120)
        rig.engine.refresh()
        self.assertEqual(rig.incidents()[0]["blast_radius"]["at_risk_ttl"], {"dc01-srv01": 480, "pdu-a": 480})
        rig.clock.advance(5)
        rig.engine.notifier.flush(rig.engine.connect)
        self.assertIn("pdu-a (TTL = 8m00s)", rig.tg.of("edit")[-1][2])

    def test_ttl_read_120_seconds_after_receipt_is_8m00s(self):
        rig = Rig(self)
        rig.send(with_ttl(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"), 600))
        rig.clock.advance(120)
        conn = rig.engine.connect()
        try:
            views, _ = rig.engine._correlate(conn, rig.clock.now())
        finally:
            conn.close()
        rig.engine._forecast(views)
        self.assertEqual(views[0].ttl, {"dc01-srv01": "TTL = 8m00s", "pdu-a": "TTL = 8m00s"})

    def test_a_resend_refreshes_the_ttl(self):
        rig = Rig(self)
        ups = alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering")
        rig.send(with_ttl(ups, 600))
        rig.clock.advance(300)                 # Alertmanager repeat_interval
        rig.send(with_ttl(ups, 240))           # Prometheus measured a faster drain
        self.assertEqual(rig.incidents()[0]["blast_radius"]["at_risk_ttl"], {"dc01-srv01": 240, "pdu-a": 240})

    def test_ttl_is_stored_for_the_incident_dashboard(self):
        """DSH-12: AT_RISK TTLs are kept in blast_radius_json (seconds) next to the four levels."""
        rig = Rig(self)
        rig.send(with_ttl(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"), 750))
        radius = rig.incidents()[0]["blast_radius"]
        self.assertEqual(radius["at_risk"], ["dc01-srv01", "pdu-a"])
        self.assertEqual(radius["at_risk_ttl"], {"dc01-srv01": 750, "pdu-a": 750})
        self.assertNotIn("at_risk_ttl", rig.tg.of("send")[0][2], "the card text is unchanged")

    def test_unknown_ttl_is_stored_as_null(self):
        rig = Rig(self)
        rig.send(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"))
        self.assertEqual(rig.incidents()[0]["blast_radius"]["at_risk_ttl"],
                         {"dc01-srv01": None, "pdu-a": None})

    def test_incident_without_at_risk_stores_no_ttl(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(0), severity="critical", host="dc01-srv01"))
        self.assertNotIn("at_risk_ttl", rig.incidents()[0]["blast_radius"])

    def test_reopened_root_gets_a_card_each_time(self):
        """CLN-01: the Engine does not dampen; keep_firing_for holds the alert at the source."""
        rig = Rig(self)
        for index, start in enumerate([at(0), at(60), at(120)]):
            rig.send(alert("Disk", "fp-disk", start, host="web-1"))
            rig.clock.advance(30)
            rig.send(alert("Disk", "fp-disk", start, status="resolved", ends=at(60 * index + 30),
                           host="web-1"))
            rig.clock.advance(30)
            rig.engine.notifier.flush(rig.engine.connect, force=True)
        self.assertEqual(len(rig.incidents()), 3)
        self.assertEqual(len(rig.tg.of("send")), 3)


class DatabaseErrorTests(unittest.TestCase):
    """CLN-02: a failing batch answers 500 and sends nothing; Alertmanager resends it.
    While the Engine is down, Prometheus' EngineFailOpenRelay reaches on-call."""

    def test_db_down_answers_500_and_sends_no_telegram(self):
        rig = Rig(self)
        boom = alert("HostDown", "fp-srv", at(30), severity="critical", host="dc01-srv01")
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            _, code = rig.send(boom)
            self.assertEqual(code, 500)
            rig.clock.advance(300)  # Alertmanager repeat_interval
            _, code = rig.send(boom)
            self.assertEqual(code, 500)
        self.assertEqual(rig.tg.calls, [])
        self.assertEqual(rig.metrics.db_errors, 2)

        outcomes, code = rig.send(boom)  # the database answers again
        self.assertEqual((outcomes, code), (["new"], 200))
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1)
        self.assertIn("gốc: dc01-srv01", sends[0][2])

    def test_watchdog_keeps_running_while_the_database_is_down(self):
        rig = Rig(self)
        watchdog = app.normalize_alert({"status": "firing", "fingerprint": "wd", "startsAt": at(0),
                                        "labels": {"alertname": "Watchdog"}}, 0)
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
            rig.clock.advance(60)
            outcomes, code = rig.send(watchdog)
        self.assertEqual((outcomes, code), (["watchdog"], 200))
        self.assertEqual(rig.metrics.last_processed, parse_time(at(90)))
        self.assertIn(f"engine_last_processed_timestamp_seconds {parse_time(at(90)):.3f}",
                      rig.metrics.render())

    def test_correlator_exception_answers_500_but_keeps_the_episode(self):
        rig = Rig(self)
        with mock.patch.object(rig.engine, "_correlate", side_effect=RuntimeError("bug")):
            outcomes, code = rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        self.assertEqual((outcomes, code), (["new"], 500))
        self.assertEqual(rig.tg.calls, [])
        self.assertEqual(rig.metrics.db_errors, 0, "a bug is not a database error")
        rig.clock.advance(5)
        rig.engine.tick()
        self.assertIn("gốc: dc01-srv01", rig.tg.of("send")[0][2])

    def test_notifier_db_error_after_send_is_not_sent_twice(self):
        rig = Rig(self)
        boom = alert("HostDown", "fp-srv", at(30), host="dc01-srv01")
        with mock.patch.object(store, "upsert_notification", side_effect=db_down):
            _, code = rig.send(boom)
        self.assertEqual(code, 500)
        self.assertEqual(len(rig.tg.of("send")), 1)
        rig.clock.advance(300)
        _, code = rig.send(boom)  # Alertmanager resends
        self.assertEqual(code, 200)
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1, "the card already went out once")
        rig.clock.advance(5)
        rig.engine.tick()  # the next flush saves the card kept in memory
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual(rig.notification(rig.incidents()[0]["id"])[0], sends[0][1])


class TelegramIsNotTheDatabaseTests(unittest.TestCase):
    """ENG-03: Telegram problems are retried, never a 500; one incident, one message."""

    def test_local_card_from_log_only_mode_is_resent(self):
        clock = SimulatedClock(at(30))
        before = Rig(self, telegram=LogOnlyTelegram(), clock=clock)
        before.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="dc01-srv01"))
        incident = before.incidents()[0]
        self.assertEqual(before.notification(incident["id"])[0], "local-1")

        # Restart with a bot token: the local card never reached Telegram.
        clock.advance(60)
        after = Rig(self, db=before.db, clock=clock)
        outcomes, code = after.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="dc01-srv01"))
        self.assertEqual((outcomes, code), (["repeat"], 200))
        after.engine.tick()
        sends = after.tg.of("send")
        self.assertEqual(len(sends), 1, "exactly one new card")
        self.assertEqual(after.notification(incident["id"])[0], sends[0][1], "notifications row overwritten")

    def test_message_id_that_is_not_a_number_is_a_telegram_error(self):
        from delivery.notifier import TelegramClient
        client = TelegramClient("123:abc", opener=lambda *_a, **_k: self.fail("must not call the API"))
        with self.assertRaises(TelegramError):
            client.edit(CHAT, "local-1", "x")
        with self.assertRaises(TelegramError):
            client.send(CHAT, "x", reply_to="local-1")

    def test_telegram_error_on_first_card_is_retried_by_tick(self):
        rig = Rig(self)
        rig.tg.fail_errors = 1
        outcomes, code = rig.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="dc01-srv01"))
        self.assertEqual((outcomes, code), (["new"], 200))
        self.assertEqual(rig.tg.calls, [])
        self.assertEqual(rig.metrics.telegram_errors, 1)
        self.assertIn('moni_engine_telegram_errors_total{reason="other"} 1', rig.metrics.render())

        rig.clock.advance(5)
        rig.engine.tick()
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1)
        self.assertIn("gốc: dc01-srv01", sends[0][2])
        self.assertEqual(rig.notification(rig.incidents()[0]["id"])[0], sends[0][1])


def vm2_topology():
    """workload-vm2 and its services, as in inventory.example.yml."""
    return dagmod.load_topology({"nodes": [
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"],
         "aliases": ["postgres", "postgres-exporter"]},
        {"id": "inventory-api", "kind": "service", "depends_on": ["workload-vm2", "workload-db"]},
        {"id": "moni-proxy", "kind": "service", "depends_on": ["workload-vm2", "inventory-api"], "aliases": ["proxy"]},
        {"id": "node-exporter", "kind": "exporter", "depends_on": ["workload-vm2"]},
        {"id": "cadvisor", "kind": "exporter", "depends_on": ["workload-vm2"]},
    ]})


def http_down(service, fingerprint, starts):
    return alert("ServiceHttpDown", fingerprint, starts, severity="critical",
                 host="workload-vm2", service=service, job="http")


class ServiceNodeTests(unittest.TestCase):
    """COR-03: causal service chain workload-db -> inventory-api -> moni-proxy."""

    def test_inventory_api_down_is_rooted_at_inventory_api_with_moni_proxy_impacted(self):
        rig = Rig(self, dag=vm2_topology())
        container = alert("ContainerDown", "fp-ctr", at(20), host="workload-vm2",
                          container_label_com_docker_compose_project="moni-workload",
                          container_label_com_docker_compose_service="inventory-api")
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)),
                 http_down("moni-proxy", "fp-proxy", at(30)),
                 container)
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "inventory-api")
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], ["moni-proxy"])
        roles = sorted(role for _, role in rig.links(incidents[0]["id"]))
        self.assertEqual(roles, ["root", "root", "symptom"], "HTTP + container alerts of inventory-api are the root")
        text = rig.tg.of("send")[0][2]
        self.assertIn("gốc: inventory-api", text)
        self.assertIn("IMPACTED: moni-proxy", text)

    def test_db_down_is_rooted_at_workload_db_with_inventory_api_and_proxy_impacted(self):
        """/livez stays 200 while pg_up=0 and /readyz=503 -> root is workload-db."""
        rig = Rig(self, dag=vm2_topology())
        db_alert = alert("WorkloadDatabaseDown", "fp-pg", at(25), severity="critical",
                         host="workload-vm2", service="postgres", job="postgres", moni_state="down")
        rig.send(db_alert,
                 http_down("inventory-api", "fp-readyz", at(30)),
                 http_down("moni-proxy", "fp-proxy-up", at(30)))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "workload-db")
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], ["inventory-api", "moni-proxy"])

    def test_proxy_only_down_is_rooted_at_moni_proxy_when_inventory_api_stays_healthy(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-proxy", at(30)))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "moni-proxy")
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], [])

    def test_host_down_is_rooted_at_the_vm_with_its_services_impacted(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-proxy", at(30)), http_down("inventory-api", "fp-inventory-api", at(30)))
        rig.clock.advance(20)
        rig.send(alert("HostDown", "fp-host", at(10), severity="critical", host="workload-vm2", job="icmp"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1, "the service incident is re-rooted, not duplicated")
        self.assertEqual(incidents[0]["root_cause"], "workload-vm2")
        self.assertEqual(incidents[0]["blast_radius"]["impacted"],
                         ["cadvisor", "inventory-api", "moni-proxy", "node-exporter", "workload-db"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_service_label_wins_over_host_and_unknown_service_does_not_fall_back(self):
        engine = Rig(self, dag=vm2_topology()).engine
        self.assertEqual(engine.node_of({"host": "workload-vm2", "service": "inventory-api"}), "inventory-api")
        # A service name that is not in the DAG never falls back to the host (lab 10/12, cards #5/#6).
        self.assertIsNone(engine.node_of({"host": "workload-vm2", "service": "unknown-svc"}))
        self.assertEqual(engine.node_of({"host": "workload-vm2",
                                         "container_label_com_docker_compose_service": "proxy"}), "moni-proxy")
        self.assertEqual(engine.node_of({"node": "cadvisor", "service": "inventory-api"}), "cadvisor")
        self.assertIsNone(engine.node_of({"host": "other-vm"}))

    def test_aliases_are_validated_and_keep_old_dag_versions(self):
        with self.assertRaisesRegex(dagmod.DagError, "already a node id"):
            dagmod.load_topology({"nodes": [{"id": "a", "aliases": ["b"]}, {"id": "b"}]})
        with self.assertRaisesRegex(dagmod.DagError, "already an alias of a"):
            dagmod.load_topology({"nodes": [{"id": "a", "aliases": ["x"]}, {"id": "b", "aliases": ["x"]}]})
        plain = dagmod.load_topology({"nodes": [{"id": "a"}]})
        self.assertNotIn("aliases", plain.canonical()["nodes"][0])
        dag = vm2_topology()
        self.assertEqual(dagmod.load_json(dag.to_json()).resolve("proxy"), "moni-proxy")


def load_seed_rows(rig):
    """What seed_incidents.sql leaves in a database: a firing demo alert on pdu-a
    and its open demo incident (dag_version seed-dsh12)."""
    conn = store.connect(rig.db)
    try:
        conn.execute("INSERT INTO dag_snapshots (dag_version, dag_json, created_at) VALUES (?, ?, ?)",
                     (store.SEED_DAG_VERSION, '{"seed": "DSH-12"}', at(0)))
        store.record_alerts(conn, "seed", [alert("PduOutletDown", "seed-pdu-a", at(0), severity="critical",
                                                 node="pdu-a", moni_state="down")])
        incident = store.open_incident(conn, "pdu-a", store.SEED_DAG_VERSION, at(0), severity="critical")
        conn.commit()
        return incident
    finally:
        conn.close()


class SeedDataTests(unittest.TestCase):
    """DSH-12b: demo rows of seed_incidents.sql never reach the Engine or Telegram."""

    def test_engine_ignores_seed_rows(self):
        rig = Rig(self)
        seed = load_seed_rows(rig)
        rig.engine.tick()
        rig.clock.advance(60)
        rig.engine.tick()
        self.assertEqual(rig.tg.calls, [], "no card for demo data")
        self.assertEqual([(i["id"], i["status"]) for i in rig.incidents()], [(seed, "open")],
                         "the demo incident is neither adopted nor resolved")
        self.assertEqual(rig.links(seed), [])

    def test_real_alert_on_the_same_root_gets_its_own_incident(self):
        rig = Rig(self)
        seed = load_seed_rows(rig)
        rig.send(alert("PduOutletDown", "fp-real", at(30), severity="critical", node="pdu-a", moni_state="down"))
        incidents = rig.incidents()
        real = [i for i in incidents if i["id"] != seed]
        self.assertEqual(len(real), 1)
        self.assertEqual(real[0]["root_cause"], "pdu-a")
        self.assertEqual(rig.incident(seed)["status"], "open")
        self.assertEqual(len(rig.links(real[0]["id"])), 1, "only the real alert, not the demo one")
        self.assertEqual(len(rig.tg.of("send")), 1)


class LabTuningTests(unittest.TestCase):
    """Findings of the 2-VM lab run: cards #14/#15, #16 and #17."""

    def test_bypass_alerts_never_become_cards(self):
        rig = Rig(self, dag=vm2_topology())
        engine_down = alert("EngineFailOpenRelay", "fp-eng", at(0), severity="critical", relayed_alert="HostDown")
        outcomes, code = rig.send(engine_down)
        self.assertEqual((outcomes, code), (["bypass"], 200))
        self.assertEqual(rig.incidents(), [])
        self.assertEqual(rig.tg.calls, [])

    def test_catch_up_skips_engine_self_alerts(self):
        rig = Rig(self, dag=vm2_topology())
        am = [{"fingerprint": f"fp-{name}", "startsAt": at(0), "annotations": {},
               "labels": {"alertname": name, "severity": "critical", "job": "webhook"}}
              for name in ("EngineDown", "EngineLagging", "EngineFailOpenRelay")]
        am.append({"fingerprint": "fp-proxy", "startsAt": at(10), "annotations": {},
                   "labels": {"alertname": "ServiceHttpDown", "severity": "critical",
                              "host": "workload-vm2", "service": "moni-proxy"}})
        rig.engine.reconciler = Reconciler(
            rig.engine, app.normalize_alert, alertmanager_url="http://am:9093",
            opener=lambda *_a, **_k: FakeResponse(json.dumps(am).encode()))
        caught = rig.engine.reconciler.catch_up()
        self.assertEqual([a["alertname"] for a in caught], ["ServiceHttpDown"])
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["moni-proxy"])

    def test_engine_alerts_stored_before_the_filter_get_their_cards_resolved(self):
        rig = Rig(self, dag=vm2_topology())
        conn = store.connect(rig.db)
        try:  # what an older Engine stored (cards #14, #15)
            store.record_alerts(conn, "old", [alert("EngineLagging", "fp-lag", at(0), severity="critical")])
            version = store.save_dag_snapshot(conn, rig.engine.dag.to_json())
            stale = store.open_incident(conn, "alert:fp-lag", version, at(0))
        finally:
            conn.close()
        rig.engine.tick()
        self.assertEqual(rig.incident(stale)["status"], "resolved")

    def test_recovered_root_gives_its_symptoms_a_grace_period(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)), http_down("moni-proxy", "fp-proxy", at(30)))
        root_inc = rig.incidents()[0]
        rig.clock.advance(120)
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)) | {"status": "resolved", "ends_at": at(150)})
        self.assertEqual(rig.incident(root_inc["id"])["status"], "resolved")
        self.assertEqual(len(rig.incidents()), 1, "moni-proxy waits: Prometheus has not re-scraped it yet")
        rig.clock.advance(4)  # the next scrape clears moni-proxy (card #16 was this 4 s ghost)
        rig.send(http_down("moni-proxy", "fp-proxy", at(30)) | {"status": "resolved", "ends_at": at(154)})
        rig.clock.advance(60)
        rig.engine.tick()
        self.assertEqual(len(rig.incidents()), 1)
        self.assertEqual(len(rig.tg.of("send")), 1, "no ghost card")

    def test_symptom_still_failing_after_the_grace_period_opens_its_own_incident(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)), http_down("moni-proxy", "fp-proxy", at(30)))
        rig.clock.advance(120)
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)) | {"status": "resolved", "ends_at": at(150)})
        rig.clock.advance(20)
        rig.engine.tick()
        self.assertEqual(len(rig.incidents()), 1, "still inside the 30 s grace")
        rig.clock.advance(15)
        rig.engine.tick()
        incidents = rig.incidents()
        self.assertEqual([(i["root_cause"], i["status"]) for i in incidents],
                         [("inventory-api", "resolved"), ("moni-proxy", "open")])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_buffering_root_without_ttl_annotation_has_no_reserve_line(self):
        # buffering is for real reserves (UPS battery); an alert with no ttl_seconds
        # has no "Gốc đang chạy dự phòng" line, its dependants are AT_RISK.
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("UpsOnBattery", "fp-ups", at(0), host="workload-vm2", moni_state="buffering"))
        incident = rig.incidents()[0]
        self.assertEqual(incident["blast_radius"]["impacted"], [])
        self.assertEqual(incident["blast_radius"]["at_risk"],
                         ["cadvisor", "inventory-api", "moni-proxy", "node-exporter", "workload-db"])
        self.assertNotIn("chạy dự phòng", rig.tg.of("send")[0][2])

    def test_anomaly_left_by_a_recovered_root_also_waits_out_the_grace(self):
        rig = Rig(self, dag=vm2_topology())
        burn = alert("ServiceSloFastBurn", "fp-burn", at(30), severity="critical", host="workload-vm2",
                     service="inventory-api", job="inventory-api", moni_state="anomaly")
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)), http_down("moni-proxy", "fp-proxy", at(30)), burn)
        rig.clock.advance(120)
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)) | {"status": "resolved", "ends_at": at(150)})
        rig.clock.advance(4)  # moni-proxy clears at the next scrape; the 5m SLO window lags behind
        rig.send(http_down("moni-proxy", "fp-proxy", at(30)) | {"status": "resolved", "ends_at": at(154)})
        self.assertEqual(len(rig.incidents()), 1, "no anomaly card inside the grace period")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assertEqual([(i["root_cause"], i["status"]) for i in rig.incidents()],
                         [("inventory-api", "resolved"), ("anomaly:inventory-api", "open")],
                         "still burning after the grace: it gets its own anomaly card")


def dc_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "ups-a", "kind": "ups"},
        {"id": "ups-b", "kind": "ups"},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"]},
        {"id": "pdu-b", "kind": "pdu", "depends_on": ["ups-b"]},
        {"id": "dc01-srv01", "kind": "server", "gate": "K_OF_N", "k": 1, "depends_on": ["pdu-a", "pdu-b"]},
    ]})


def on_battery(ups, starts, **kw):
    return alert("UpsOnBattery", f"fp-batt-{ups}", starts, host=ups, moni_state="buffering", **kw)


def battery_low(ups, starts, **kw):
    return alert("UpsBatteryLow", f"fp-low-{ups}", starts, severity="critical", host=ups,
                 moni_state="buffering", **kw)


def output_lost(ups, starts, **kw):
    return alert("UpsOutputLost", f"fp-lost-{ups}", starts, severity="critical", host=ups,
                 moni_state="down", **kw)


def resolved(item, ends):
    return item | {"status": "resolved", "ends_at": ends}


class BufferingToDownTests(unittest.TestCase):
    """ENG-09: a UPS that runs out of battery keeps its incident and its card."""

    def event_trail(self, rig):
        conn = store.connect(rig.db)
        try:
            return conn.execute(
                "SELECT ep.alertname, ev.status, ev.outcome, ie.incident_id FROM events ev"
                " JOIN episodes ep ON ep.id = ev.episode_id"
                " JOIN incident_episodes ie ON ie.episode_id = ep.id ORDER BY ev.id").fetchall()
        finally:
            conn.close()

    def battery_runs_out(self, rig, ups="ups-a"):
        """UpsOnBattery, UpsBatteryLow, both resolve when the battery is empty, then UpsOutputLost."""
        rig.send(on_battery(ups, at(0)))
        rig.clock.advance(60)
        rig.send(battery_low(ups, at(60)))
        rig.clock.advance(60)
        # Depleted: upsOutputSource 5 -> 2. The buffering alerts resolve at once ...
        rig.send(resolved(on_battery(ups, at(0)), at(120)), resolved(battery_low(ups, at(60)), at(120)))
        rig.clock.advance(15)
        rig.engine.tick()
        rig.clock.advance(15)
        rig.engine.tick()
        # ... UpsOutputLost only after its own `for: 30s`.
        rig.send(output_lost(ups, at(150)))

    def test_battery_running_out_upgrades_the_same_incident(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)))
        first = rig.incidents()[0]
        self.assertEqual(first["blast_radius"]["at_risk"], ["pdu-a"])
        rig.clock.advance(60)
        rig.send(battery_low("ups-a", at(60)))
        rig.clock.advance(60)
        rig.send(resolved(on_battery("ups-a", at(0)), at(120)), resolved(battery_low("ups-a", at(60)), at(120)))
        held = rig.incident(first["id"])
        self.assertEqual(held["status"], "open", "no root signal for a moment is not a recovery")
        self.assertEqual(held["severity"], "critical", "the card does not fall back to warning in the gap")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assertEqual(rig.incident(first["id"])["status"], "open")
        rig.send(output_lost("ups-a", at(150)))
        rig.clock.advance(6)   # coalesced edits go out after 3-5 s
        rig.engine.tick()

        incidents = rig.incidents()
        self.assertEqual([(i["id"], i["root_cause"], i["status"]) for i in incidents],
                         [(first["id"], "ups-a", "open")])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], ["pdu-a"])
        self.assertEqual(incidents[0]["blast_radius"]["at_risk"], [])
        self.assertEqual(len(rig.tg.of("send")), 1, "one card from start to end")
        self.assertIn("UpsOutputLost@ups-a", rig.tg.calls[-1][2])

    def test_events_show_buffering_then_down_on_one_incident(self):
        rig = Rig(self, dag=dc_topology())
        self.battery_runs_out(rig)
        trail = self.event_trail(rig)
        self.assertEqual([(name, status, outcome) for name, status, outcome, _ in trail], [
            ("UpsOnBattery", "firing", "new"),
            ("UpsBatteryLow", "firing", "new"),
            ("UpsOnBattery", "resolved", "resolve"),
            ("UpsBatteryLow", "resolved", "resolve"),
            ("UpsOutputLost", "firing", "new"),
        ])
        self.assertEqual({incident_id for *_, incident_id in trail}, {rig.incidents()[0]["id"]})

    def test_down_before_the_battery_alert_resolves(self):
        # The order of the ticket: UpsOnBattery, UpsOutputLost, then UpsOnBattery resolve.
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)))
        rig.clock.advance(60)
        rig.send(output_lost("ups-a", at(60)))
        rig.clock.advance(15)
        rig.send(resolved(on_battery("ups-a", at(0)), at(75)))
        rig.clock.advance(120)
        rig.engine.tick()
        incidents = rig.incidents()
        self.assertEqual([(i["root_cause"], i["status"], i["severity"]) for i in incidents],
                         [("ups-a", "open", "critical")])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], ["pdu-a"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_back_on_mains_resolves_once_the_hold_is_over(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)))
        rig.clock.advance(60)
        rig.send(resolved(on_battery("ups-a", at(0)), at(60)))
        incident = rig.incidents()[0]
        rig.clock.advance(80)
        rig.engine.tick()
        self.assertEqual(rig.incident(incident["id"])["status"], "open")
        rig.clock.advance(15)
        rig.engine.tick()
        self.assertEqual(rig.incident(incident["id"])["status"], "resolved")
        self.assertEqual(len(rig.incidents()), 1)

    def test_down_root_never_held(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(output_lost("ups-a", at(0)))
        rig.clock.advance(60)
        rig.send(resolved(output_lost("ups-a", at(0)), at(60)))
        self.assertEqual(rig.incidents()[0]["status"], "resolved")

    def test_pdu_alarm_inside_the_hold_stays_under_the_ups(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)))
        rig.clock.advance(60)
        rig.send(resolved(on_battery("ups-a", at(0)), at(60)))
        rig.clock.advance(20)
        # Redfish is scraped on its own cycle: PduNoOutput may beat UpsOutputLost.
        rig.send(alert("PduNoOutput", "fp-pdu-a", at(80), severity="critical", host="pdu-a", moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["ups-a"])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], ["pdu-a"])
        rig.clock.advance(10)
        rig.send(output_lost("ups-a", at(90)))
        self.assertEqual(len(rig.incidents()), 1)
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_restart_inside_the_hold_keeps_it(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)))
        rig.clock.advance(60)
        rig.send(resolved(on_battery("ups-a", at(0)), at(60)))
        rig.clock.advance(10)
        again = Rig(self, dag=dc_topology(), db=rig.db, clock=rig.clock, telegram=rig.tg)
        again.engine.tick()
        again.send(output_lost("ups-a", at(70)))
        self.assertEqual([(i["root_cause"], i["status"]) for i in again.incidents()], [("ups-a", "open")])

    def test_blackout_gives_one_card_per_ups(self):
        rig = Rig(self, dag=dc_topology())
        rig.send(on_battery("ups-a", at(0)), on_battery("ups-b", at(0)))
        rig.clock.advance(60)
        rig.send(resolved(on_battery("ups-a", at(0)), at(60)), resolved(on_battery("ups-b", at(0)), at(60)))
        rig.clock.advance(30)
        rig.send(output_lost("ups-a", at(90)), output_lost("ups-b", at(90)),
                 alert("ServerPowerOff", "fp-srv", at(90), severity="critical", host="dc01-srv01",
                       moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual(sorted((i["root_cause"], i["status"]) for i in incidents),
                         [("ups-a", "open"), ("ups-b", "open")])
        self.assertEqual(len(rig.tg.of("send")), 2)


def mains_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "mains", "kind": "mains"},
        {"id": "ups-a", "kind": "ups", "depends_on": ["mains"]},
        {"id": "ups-b", "kind": "ups", "depends_on": ["mains"]},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"]},
        {"id": "pdu-b", "kind": "pdu", "depends_on": ["ups-b"]},
        {"id": "dc01-srv01", "kind": "server", "gate": "K_OF_N", "k": 1, "depends_on": ["pdu-a", "pdu-b"]},
    ]})


def mains_lost(starts, **kw):
    return alert("MainsPowerLost", "fp-mains", starts, severity="critical", node="mains",
                 moni_state="down", **kw)


class MainsRootTests(unittest.TestCase):
    """DC-04: a site blackout is one incident rooted at mains."""

    def test_blackout_is_one_incident_at_mains_until_the_batteries_run_out(self):
        rig = Rig(self, dag=mains_topology())
        rig.send(mains_lost(at(0)))
        rig.send(on_battery("ups-a", at(0)))
        rig.clock.advance(20)
        rig.send(on_battery("ups-b", at(20)))   # scraped later in the 30 s cycle
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["mains"])
        radius = incidents[0]["blast_radius"]
        self.assertEqual(radius["at_risk"], ["dc01-srv01", "pdu-a", "pdu-b", "ups-a", "ups-b"])
        self.assertEqual(radius["impacted"], [])

        rig.clock.advance(100)
        rig.send(resolved(on_battery("ups-a", at(0)), at(120)), resolved(on_battery("ups-b", at(20)), at(120)))
        rig.clock.advance(30)
        rig.send(output_lost("ups-a", at(150)), output_lost("ups-b", at(150)),
                 alert("ServerPowerOff", "fp-srv", at(150), severity="critical", host="dc01-srv01",
                       moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual([(i["root_cause"], i["status"]) for i in incidents], [("mains", "open")])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"],
                         ["dc01-srv01", "pdu-a", "pdu-b", "ups-a", "ups-b"])
        self.assertEqual(len(rig.tg.of("send")), 1, "one card for the whole blackout")

    def test_ups_alert_a_moment_before_mains_moves_to_mains_on_the_same_card(self):
        rig = Rig(self, dag=mains_topology())
        rig.send(on_battery("ups-a", at(0)))
        first = rig.incidents()[0]
        rig.send(mains_lost(at(0)))
        rig.clock.advance(20)
        rig.send(on_battery("ups-b", at(20)))
        incidents = rig.incidents()
        self.assertEqual([(i["id"], i["root_cause"]) for i in incidents], [(first["id"], "mains")])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_one_ups_on_battery_is_still_rooted_at_that_ups(self):
        rig = Rig(self, dag=mains_topology())
        rig.send(on_battery("ups-a", at(0)))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["ups-a"])
        self.assertEqual(incidents[0]["blast_radius"]["at_risk"], ["pdu-a"])


def dc05_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "mains", "kind": "mains"},
        {"id": "ups-a", "kind": "ups", "depends_on": ["mains"]},
        {"id": "ups-b", "kind": "ups", "depends_on": ["mains"]},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"]},
        {"id": "pdu-b", "kind": "pdu", "depends_on": ["ups-b"]},
        {"id": "dc01-srv01-power", "kind": "power", "gate": "K_OF_N", "k": 1, "depends_on": ["pdu-a", "pdu-b"]},
        {"id": "sw-01", "kind": "switch", "gate": "K_OF_N", "k": 1, "depends_on": ["pdu-a", "pdu-b"]},
        {"id": "dc01-srv01", "kind": "server", "gate": "ALL", "depends_on": ["dc01-srv01-power", "sw-01"]},
        {"id": "rack-01-env", "kind": "sensor"},
    ]})


class SwitchAndPowerGroupTests(unittest.TestCase):
    """DC-05: the server needs power (either feed) and the switch (one gate per node)."""

    def test_dead_switch_is_the_root_of_the_server_losing_network(self):
        rig = Rig(self, dag=dc05_topology())
        rig.send(alert("SwitchUnreachable", "fp-sw", at(0), host="sw-01", moni_state="unknown"))
        rig.clock.advance(60)
        rig.send(alert("ServerNetworkLinkDown", "fp-net", at(30), severity="critical", host="dc01-srv01"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["sw-01"])
        radius = incidents[0]["blast_radius"]
        self.assertEqual(radius["impacted"], ["dc01-srv01"])
        self.assertEqual(radius["unknown"], ["sw-01"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_one_ups_down_degrades_power_group_and_switch_but_not_the_server(self):
        rig = Rig(self, dag=dc05_topology())
        rig.send(alert("UpsOutputLost", "fp-ups-b", at(0), severity="critical", host="ups-b"),
                 alert("PduNoOutput", "fp-pdu-b", at(1), severity="critical", host="pdu-b"),
                 alert("ServerPsuRedundancyLost", "fp-psu", at(2), host="dc01-srv01", moni_state="anomaly"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["ups-b"])
        radius = incidents[0]["blast_radius"]
        self.assertEqual(radius["impacted"], ["pdu-b"])
        self.assertEqual(radius["degraded"], ["dc01-srv01-power", "sw-01"])
        self.assertNotIn("dc01-srv01", radius["impacted"] + radius["degraded"])
        self.assertIn("ServerPsuRedundancyLost", rig.tg.calls[-1][2])

    def test_rack_temperature_is_an_anomaly_card_of_its_own(self):
        rig = Rig(self, dag=dc05_topology())
        rig.send(alert("RackTempHigh", "fp-temp", at(0), host="rack-01-env", moni_state="anomaly"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["anomaly:rack-01-env"])




class SimulatedCardTests(unittest.TestCase):
    """CLN-06: simulated nodes are marked "(mô phỏng)" on the Telegram card."""

    def test_simulated_nodes_get_the_suffix_real_ones_do_not(self):
        dag = dagmod.load_topology({"nodes": [
            {"id": "ups-a", "kind": "ups", "simulated": True},
            {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"], "simulated": True},
            {"id": "workload-vm2", "kind": "vm"},
        ]})
        rig = Rig(self, dag=dag)
        rig.send(alert("UpsOutputLost", "fp-ups", at(0), severity="critical", host="ups-a", moni_state="down"),
                 alert("HostDown", "fp-vm2", at(0), severity="critical", host="workload-vm2", moni_state="down"))
        cards = {c[2].split("gốc: ", 1)[1].splitlines()[0]: c[2] for c in rig.tg.of("send")}
        self.assertEqual(sorted(cards), ["ups-a (mô phỏng)", "workload-vm2"])
        self.assertIn("IMPACTED: pdu-a (mô phỏng)", cards["ups-a (mô phỏng)"])
        self.assertNotIn("mô phỏng", cards["workload-vm2"])

    def test_simulated_anomaly_card(self):
        dag = dagmod.load_topology({"nodes": [{"id": "rack-01-env", "kind": "sensor", "simulated": True}]})
        rig = Rig(self, dag=dag)
        rig.send(alert("RackTempHigh", "fp-temp", at(0), host="rack-01-env", moni_state="anomaly"))
        self.assertIn("tại: rack-01-env (mô phỏng)", rig.tg.of("send")[0][2])


class ReconcilerTests(unittest.TestCase):
    def test_restart_catches_up_and_checks_up_before_closing(self):
        rig = Rig(self)
        # Before the crash: two alerts stored normally.
        rig.send(alert("Disk", "fp-old", at(0), host="web-1"))
        rig.send(alert("Disk", "fp-blind", at(0), host="web-2"))
        # Then the database died: the batch answered 500 and nothing was stored.
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            _, code = rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        self.assertEqual(code, 500)
        sent_before = len(rig.tg.of("send"))

        # Restart: new Engine, empty RAM, same database and Telegram chat.
        am = [{"fingerprint": "fp-srv", "startsAt": at(30),
               "labels": {"alertname": "HostDown", "host": "dc01-srv01", "severity": "critical"},
               "annotations": {}, "status": {"state": "active"}},
              {"fingerprint": "fp-new", "startsAt": at(40), "labels": {"alertname": "Cpu", "host": "web-3",
                                                                       "severity": "warning"},
               "annotations": {}, "status": {"state": "active"}},
              {"fingerprint": "wd", "startsAt": at(0), "labels": {"alertname": "Watchdog"}}]
        up = {"web-1": "1", "web-2": None}

        def opener(url, timeout=None):
            if "/api/v2/alerts" in url:
                return FakeResponse(json.dumps(am).encode())
            host = "web-1" if "web-1" in url else "web-2"
            result = [] if up[host] is None else [{"value": [0, up[host]]}]
            return FakeResponse(json.dumps({"status": "success",
                                            "data": {"resultType": "vector", "result": result}}).encode())
        rig.clock.advance(120)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(again.engine, app.normalize_alert,
                                             alertmanager_url="http://am:9093",
                                             prometheus_url="http://prometheus:9090", opener=opener)
        report = again.engine.reconciler.startup()

        self.assertNotIn("wal", report)
        self.assertEqual(report["caught_up"], 2)
        # fp-srv is active in Alertmanager again, so only fp-blind turns UNKNOWN.
        self.assertEqual(report["stale"], {"closed": 1, "unknown": 1})
        by_root = {i["root_cause"]: i for i in again.incidents()}
        self.assertEqual(by_root["alert:fp-old"]["status"], "resolved", "up == 1: closed")
        self.assertEqual(by_root["alert:fp-blind"]["status"], "open", "no data: not closed")
        self.assertEqual(by_root["dc01-srv01"]["status"], "open")
        self.assertEqual(by_root["alert:fp-new"]["status"], "open")
        # The alert lost while the database was down came back through catch-up.
        self.assertEqual(len(rig.tg.of("send")), sent_before + 2)


class RateLimitTests(unittest.TestCase):
    def test_token_bucket_one_per_second_twenty_per_minute(self):
        clock = SimulatedClock(T0)
        bucket = TokenBucket(clock)
        stamps = []
        for _ in range(45):
            bucket.wait()
            stamps.append(clock.now())
        gaps = [b - a for a, b in zip(stamps, stamps[1:])]
        self.assertGreaterEqual(min(gaps), 1.0)
        for start in stamps:
            self.assertLessEqual(sum(1 for s in stamps if start <= s < start + 60), 20)

    def test_429_retry_after_is_honoured(self):
        clock = SimulatedClock(T0)
        tg = FakeTelegram(clock, fail_429=[7])
        limited = RateLimitedTelegram(tg, clock)
        message_id = limited.send(CHAT, "x")
        self.assertEqual(tg.of("send")[0][1], message_id)
        self.assertEqual(clock.now() - parse_time(T0), 7)
        self.assertEqual(limited.retries_after_429, 1)
        limited.send(CHAT, "y")  # the next slot also respects the 1 s spacing
        self.assertGreaterEqual(tg.of("send")[1][3] - tg.of("send")[0][3], 1)

    def test_429_through_the_pipeline_still_delivers_once(self):
        rig = Rig(self)
        rig.tg._fail = [5, 5]
        _, code = rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        self.assertEqual(code, 200)
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual(rig.tg.of("send")[0][3], parse_time(at(40)))

    def test_edits_are_coalesced_three_to_five_seconds(self):
        clock = SimulatedClock(T0)
        tg = FakeTelegram(clock)
        notifier = Notifier(RateLimitedTelegram(tg, clock), CHAT, clock)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        db = str(pathlib.Path(tmp.name) / "n.db")
        conn = store.connect(db)
        self.addCleanup(conn.close)
        version = store.save_dag_snapshot(conn, topology().to_json())
        incident = store.open_incident(conn, "ups-a", version, T0)
        notifier.publish(conn, incident, "v1")
        for text in ("v2", "v3", "v4"):  # a change every 2 s keeps resetting the 3 s quiet time
            clock.advance(2)
            notifier.publish(conn, incident, text)
            notifier.flush()
        self.assertEqual(tg.of("edit"), [], "not yet: 6 s since v2 but 5 s cap starts at v2 (t=2)")
        clock.advance(1)  # t = 7 = first change (2) + 5
        self.assertEqual(notifier.flush(), 1)
        self.assertEqual([e[2] for e in tg.of("edit")], ["v4"])
        notifier.publish(conn, incident, "v4")
        self.assertEqual(notifier.flush(force=True), 0, "same hash: no edit")


class MetricsTests(unittest.TestCase):
    def test_metrics_expose_engine_series(self):
        rig = Rig(self)
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01"))
        text = rig.metrics.render()
        self.assertIn("# TYPE engine_last_processed_timestamp_seconds gauge", text)
        self.assertIn("moni_webhook_db_errors_total 1", text)
        self.assertNotIn("moni_engine_fail", text)



def high_cpu(fingerprint, starts, host="workload-vm2"):
    return alert("HostHighCpu", fingerprint, starts, host=host, job="node", moni_state="anomaly")


class AnomalyTests(unittest.TestCase):
    """COR-04: an anomaly (moni_state: anomaly) is never an outage."""

    def test_high_cpu_alone_impacts_nothing_and_gets_an_anomaly_card(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(high_cpu("fp-cpu", at(0)))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "anomaly:workload-vm2")
        self.assertEqual(incidents[0]["blast_radius"], {})
        self.assertEqual(rig.engine._obs, {}, "an anomaly never becomes obs(v)")
        text = rig.tg.of("send")[0][2]
        self.assertIn("[ANOMALY] Bất thường", text)
        self.assertIn("tại: workload-vm2", text)
        self.assertNotIn("IMPACTED", text)

    def test_resolved_anomaly_edits_its_own_card(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(high_cpu("fp-cpu", at(0)))
        rig.clock.advance(300)
        rig.send(alert("HostHighCpu", "fp-cpu", at(0), status="resolved", ends=at(280),
                       host="workload-vm2", job="node", moni_state="anomaly"))
        rig.clock.advance(5)  # past the 3-5 s edit coalescing window
        rig.engine.tick()
        self.assertEqual(rig.incidents()[0]["status"], "resolved")
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertIn("[RESOLVED] Bất thường", rig.tg.of("edit")[-1][2])

    def test_slo_burn_on_a_live_service_is_an_anomaly_of_that_service(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("ServiceSloSlowBurn", "fp-slo", at(0), host="workload-vm2", service="inventory-api",
                       moni_state="anomaly"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["anomaly:inventory-api"])

    def test_anomaly_above_the_root_keeps_its_own_card(self):
        """High CPU on the machine is not explained by its proxy being down."""
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-proxy", at(0)), high_cpu("fp-cpu", at(5)))
        roots = sorted(i["root_cause"] for i in rig.incidents())
        self.assertEqual(roots, ["anomaly:workload-vm2", "moni-proxy"])

    def test_anomaly_on_a_node_below_the_root_is_a_symptom_of_it(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("HostDown", "fp-host", at(0), severity="critical", host="workload-vm2", job="icmp"),
                 alert("ServiceSloFastBurn", "fp-slo", at(5), severity="critical",
                       host="workload-vm2", service="inventory-api", moni_state="anomaly"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["workload-vm2"])
        roles = sorted(role for _, role in rig.links(incidents[0]["id"]))
        self.assertEqual(roles, ["root", "symptom"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertIn("ServiceSloFastBurn", rig.tg.of("send")[0][2])

    def test_open_anomaly_card_is_kept_when_an_outage_starts_later(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(high_cpu("fp-cpu", at(0)))
        rig.clock.advance(60)
        rig.send(alert("HostDown", "fp-host", at(60), severity="critical", host="workload-vm2", job="icmp"))
        roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(roots, ["anomaly:workload-vm2", "workload-vm2"])

    def test_anomaly_outside_the_dag_still_gets_an_anomaly_card(self):
        """Lab 07/12, incident #18: an anomaly on monitoring-vm1 (not a DAG node) came
        out as a red outage card rooted at alert:<fp>. (Then AlertmanagerNotificationFailed;
        since L12 that one bypasses the Engine, so another self-monitoring anomaly.)"""
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("PrometheusTSDBNearCap", "fp-am", at(0), severity="critical",
                       host="monitoring-vm1", moni_state="anomaly"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["anomaly:monitoring-vm1"])
        self.assertEqual(incidents[0]["blast_radius"], {})
        text = rig.tg.of("send")[0][2]
        self.assertIn("[ANOMALY] Bất thường", text)
        self.assertIn("tại: monitoring-vm1", text)
        self.assertNotIn("alert:", text)

    def test_l7_container_alert_names_the_container(self):
        """L7: lab 11/12 #55 said ContainerHighMemory@workload-vm2 without naming alloy."""
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("ContainerHighMemory", "fp-mem", at(0), host="workload-vm2", moni_state="anomaly",
                       container_label_com_docker_compose_project="moni-workload",
                       container_label_com_docker_compose_service="alloy"))
        text = rig.tg.of("send")[0][2]
        self.assertIn("ContainerHighMemory@workload-vm2/alloy", text)

    def test_l12_alertmanager_delivery_alert_bypasses_the_engine(self):
        """L12: it is about the path to the Engine, so it goes to telegram-direct only.
        Lab 11/12 #59: the Reconciler pulled it from Alertmanager into a second card."""
        from storage import reconciler as recmod
        self.assertIn("AlertmanagerNotificationFailed", app.BYPASS_ALERTS)
        self.assertIn("AlertmanagerNotificationFailed", recmod.BYPASS_ALERTS)
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("AlertmanagerNotificationFailed", "fp-am", at(0), severity="critical",
                       host="monitoring-vm1", integration="webhook", receiver_name="engine",
                       moni_state="anomaly"))
        self.assertEqual(rig.incidents(), [])
        self.assertEqual(rig.tg.of("send"), [])

    def test_unmapped_outage_still_uses_the_per_alert_card(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("HostDown", "fp-x", at(0), severity="critical", host="other-vm", moni_state="down"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["alert:fp-x"])

    def test_resolved_card_keeps_its_alert_list(self):
        """Lab 07/12, incidents #21 and #22: the RESOLVED edit lost the "Cảnh báo:" line."""
        rig = Rig(self, dag=vm2_topology())
        rig.send(high_cpu("fp-cpu", at(0)))
        rig.clock.advance(300)
        rig.send(alert("HostHighCpu", "fp-cpu", at(0), status="resolved", ends=at(280),
                       host="workload-vm2", job="node", moni_state="anomaly"))
        rig.clock.advance(5)
        rig.engine.tick()
        final = rig.tg.of("edit")[-1][2]
        self.assertIn("[RESOLVED]", final)
        self.assertIn("• Tín hiệu: HostHighCpu@workload-vm2", final)

    def test_missing_state_label_still_means_down(self):
        """Backward compatible: rules without moni_state keep their outage meaning
        (tests/test_alert_rules.py makes every real rule declare one) and emit a WARNING."""
        rig = Rig(self, dag=vm2_topology())
        with self.assertLogs("webhook", level="WARNING") as logs:
            rig.send(alert("HostHighCpu", "fp-cpu", at(0), host="workload-vm2", job="node"))
        self.assertEqual(rig.incidents()[0]["root_cause"], "workload-vm2")
        joined = "\n".join(logs.output)
        self.assertIn("moni_state", joined)
        self.assertIn("alertname=HostHighCpu", joined)
        self.assertIn("fingerprint=fp-cpu", joined)

    def test_invalid_state_label_warns_and_falls_back_to_down(self):
        rig = Rig(self, dag=vm2_topology())
        with self.assertLogs("webhook", level="WARNING") as logs:
            rig.send(alert("CustomAlert", "fp-bad", at(0), host="workload-vm2", moni_state="degraded_weird"))
        self.assertEqual(rig.incidents()[0]["root_cause"], "workload-vm2")
        joined = "\n".join(logs.output)
        self.assertIn("degraded_weird", joined)
        self.assertIn("alertname=CustomAlert", joined)
        self.assertIn("fingerprint=fp-bad", joined)

    def test_lost_measurement_marks_only_the_exporter_unknown(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(alert("ExporterDown", "fp-exp", at(0), host="workload-vm2", job="node",
                       node="node-exporter", moni_state="unknown"))
        self.assertEqual(rig.engine._obs, {"node-exporter": app.UNKNOWN})
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["node-exporter"])
        self.assertEqual(rig.incidents()[0]["blast_radius"]["impacted"], [])



def dc_vm2_topology():
    """workload-vm2 powered by the DC branch (SNMP/Redfish) before DC-01 is deployed."""
    return dagmod.load_topology({"nodes": [
        {"id": "ups-a", "kind": "ups"},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"]},
        {"id": "dc01-srv01", "kind": "server", "depends_on": ["pdu-a"]},
        {"id": "workload-vm2", "kind": "vm", "depends_on": ["dc01-srv01"]},
        {"id": "node-exporter", "kind": "exporter", "depends_on": ["workload-vm2"]},
    ]})


class ActiveSourceTests(unittest.TestCase):
    """ENG-05 (lab 07/12, incident #22): never wait for a source nothing scrapes."""

    def run_exporter_down(self, active):
        rig = Rig(self, dag=dc_vm2_topology())
        rig.engine.active_sources = active
        rig.send(alert("Watchdog", "wd", at(0), severity="none"))
        rig.send(alert("ExporterDown", "fp-exp", at(30), host="workload-vm2", job="node",
                       node="node-exporter", moni_state="unknown"))
        for _ in range(10):
            rig.clock.advance(5)
            rig.engine.tick()
        return rig.incidents()[0]

    def test_undeployed_oob_source_is_not_waited_for(self):
        incident = self.run_exporter_down({"prometheus"})
        self.assertIsNotNone(incident["root_locked_at"], "locks within the 30 s Prometheus lag")
        self.assertFalse(incident["stabilized_by_timeout"])

    def test_deployed_but_silent_oob_source_is_still_waited_for(self):
        incident = self.run_exporter_down({"prometheus", "oob"})
        self.assertIsNone(incident["root_locked_at"], "spec 3.2: a silent source holds the lock until T_max")

    def test_engine_sources_from_environment(self):
        with mock.patch.dict("os.environ", {"ENGINE_SOURCES": "prometheus, oob, bogus"}, clear=False):
            engine = app.Engine.from_env(str(pathlib.Path(tempfile.mkdtemp()) / "h.db"))
        self.assertEqual(engine.active_sources, {"prometheus", "oob"})



class RestartSeverityTests(unittest.TestCase):
    """ENG-04 (lab 07/12 17:49): a restart must not invent a CRITICAL rise."""

    def critical_outage(self, rig):
        rig.send(alert("HostDown", "fp-host", at(0), severity="critical", host="workload-vm2",
                       job="icmp", moni_state="down"))

    def restart(self, rig):
        return Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock, dag=vm2_topology())

    def replies(self, rig):
        return [c for c in rig.tg.of("reply") if "tăng lên CRITICAL" in c[2]]

    def test_open_critical_incident_survives_a_restart_without_a_reply(self):
        rig = Rig(self, dag=vm2_topology())
        self.critical_outage(rig)
        sends = len(rig.tg.of("send"))
        again = self.restart(rig)
        again.engine.refresh()
        again.clock.advance(5)
        again.engine.tick()
        self.assertEqual(self.replies(again), [])
        self.assertEqual(len(again.tg.of("send")), sends, "no new sendMessage either")

    def test_resolved_critical_incident_never_gets_a_reply(self):
        rig = Rig(self, dag=vm2_topology())
        self.critical_outage(rig)
        again = self.restart(rig)
        again.clock.advance(120)
        again.send(alert("HostDown", "fp-host", at(0), status="resolved", ends=at(100), severity="critical",
                         host="workload-vm2", job="icmp", moni_state="down"))
        again.clock.advance(5)
        again.engine.tick()
        self.assertEqual(again.incidents()[0]["status"], "resolved")
        self.assertEqual(self.replies(again), [])

    def test_real_rise_while_open_rings_exactly_once(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(high_cpu("fp-cpu", at(0)))
        rig.clock.advance(10)
        rig.send(alert("ServiceSloFastBurn", "fp-slo", at(10), severity="critical", host="workload-vm2",
                       moni_state="anomaly"))
        rig.clock.advance(5)
        rig.engine.tick()
        replies = self.replies(rig)
        self.assertEqual(len(replies), 1)
        self.assertIn("‼️ Bất thường #", replies[0][2])
        again = self.restart(rig)
        again.engine.refresh()
        self.assertEqual(len(self.replies(again)), 1, "the stored severity is critical now")

    def test_card_lists_both_services(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-proxy", at(0)), http_down("inventory-api", "fp-pod", at(5)))
        text = rig.tg.of("send")[0][2]
        self.assertIn("ServiceHttpDown@moni-proxy", text)
        self.assertIn("ServiceHttpDown@inventory-api", text)

    def test_new_dag_version_supersedes_instead_of_resolving(self):
        # Older DAG version that does not model services yet: moni-proxy is declared an alias of
        # its VM (an unmapped service label no longer falls back to the host on its own).
        flat = dagmod.load_topology({"nodes": [{"id": "workload-vm2", "kind": "vm", "aliases": ["moni-proxy"]}]})
        rig = Rig(self, dag=flat)
        rig.send(http_down("moni-proxy", "fp-proxy", at(0)))
        old = rig.incidents()[0]
        self.assertEqual(old["root_cause"], "workload-vm2")
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock, dag=vm2_topology())
        again.clock.advance(30)
        again.engine.refresh()
        again.clock.advance(5)
        again.engine.tick()
        roots = {i["root_cause"]: i for i in again.incidents()}
        self.assertEqual(roots["moni-proxy"]["status"], "open")
        last_edit = [c for c in again.tg.of("edit") if c[1] == again.notification(old["id"])[0]][-1][2]
        self.assertIn(f"được thay thế bởi sự cố #{roots['moni-proxy']['id']} (gốc mới: moni-proxy)", last_edit)
        self.assertNotIn("RESOLVED", last_edit)


def _telegram_final_state(tg: FakeTelegram) -> tuple[dict[str, str], list[tuple[str, str]]]:
    """(message_id -> final rendered text, [(reply_to_id, text)]) from FakeTelegram log."""
    cards: dict[str, str] = {}
    replies: list[tuple[str, str]] = []
    for kind, msg_id, text, _ts, reply_to in tg.calls:
        if kind == "send" and reply_to is not None:
            replies.append((str(reply_to), text))
        elif kind == "send":
            cards[str(msg_id)] = text
        elif kind == "edit":
            cards[str(msg_id)] = text
    return cards, replies


class StateReconstructionAndInvarianceTests(unittest.TestCase):
    """ENG-08 (#192): PostgreSQL as the single source of truth across restarts."""

    def _restart_rig(self, prev: Rig, dag=None) -> Rig:
        return Rig(
            self, db=prev.db, telegram=prev.tg,
            clock=prev.clock, dag=dag or prev.engine.dag,
        )

    def test_watermarks_reconstruct_from_event_time_not_received_time(self):
        """A delayed OOB event received at t=150 with starts_at=t=0 must NOT advance
        W_oob to 150 - 90 = 60 and lock an incident opened at t=30."""
        clock = SimulatedClock(at(150))
        rig = Rig(self, dag=topology(), clock=clock)
        rig.send(alert("HostDown", "fp-srv", at(30), host="dc01-srv01", moni_state="down"))
        rig.send(alert("UpsOnBattery", "fp-ups", at(0), node="ups-a", moni_state="buffering"))
        self.assertIsNone(rig.incidents()[0]["root_locked_at"])

        restarted = self._restart_rig(rig)
        restarted.clock.advance(5)
        restarted.engine.tick()
        self.assertIsNone(
            restarted.incidents()[0]["root_locked_at"],
            "W_oob must come from event-time starts_at (t=0), never last_received_at (t=150)",
        )

    def test_grace_reconstructs_via_symptom_join_across_restart(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-ng", at(30)), http_down("inventory-api", "fp-pod", at(30)))
        rig.clock.advance(60)
        rig.send(http_down("moni-proxy", "fp-ng", at(30)) | {"status": "resolved", "ends_at": at(90)})

        # Restart 2 s into the 30 s grace window while inventory-api is still firing in DB.
        rig.clock.advance(2)
        restarted = self._restart_rig(rig)
        restarted.engine.tick()
        self.assertEqual(len(restarted.incidents()), 1, "reconstructed symptom grace suppresses ghost card")
        restarted.clock.advance(3)
        restarted.send(http_down("inventory-api", "fp-pod", at(30)) | {"status": "resolved", "ends_at": at(95)})
        restarted.clock.advance(5)
        restarted.engine.tick()
        self.assertEqual(len(restarted.incidents()), 1)
        self.assertEqual(len(restarted.tg.of("send")), 1)

    def test_forced_unknown_and_pending_resolved_edit_survive_restarts(self):
        rig = Rig(self, dag=vm2_topology())
        rig.send(http_down("moni-proxy", "fp-proxy", at(0)))
        rig.engine.mark_unknown(["fp-proxy"])

        r1 = self._restart_rig(rig)
        r1.engine.refresh()
        self.assertEqual(r1.engine._obs.get("moni-proxy"), app.UNKNOWN)

        r1.clock.advance(20)
        r1.send(http_down("moni-proxy", "fp-proxy", at(0)) | {"status": "resolved", "ends_at": at(20)})
        self.assertNotIn("[RESOLVED]", _telegram_final_state(r1.tg)[0]["101"])

        r2 = self._restart_rig(r1)
        r2.clock.advance(5)
        r2.engine.tick()
        self.assertIn("[RESOLVED]", _telegram_final_state(r2.tg)[0]["101"])

    def _run_scenario(self, restart_after_steps: set[int]):
        """16-step lab scenario: proxy outage + recovery stagger, Postgres outage (HTTP 500,
        Alertmanager resends) + recovery, a 3rd reopening, warning->critical escalation, and dag_version change."""
        vm2 = vm2_topology()
        # Older DAG version that does not model services yet: moni-proxy is declared an alias of
        # its VM (an unmapped service label no longer falls back to the host on its own).
        flat = dagmod.load_topology({"nodes": [{"id": "workload-vm2", "kind": "vm", "aliases": ["moni-proxy"]}]})
        clock = SimulatedClock(at(10))
        rig = Rig(self, dag=vm2, clock=clock)

        steps = [
            # 1. Watchdog marks Prometheus alive.
            lambda r: r.send(alert("Watchdog", "wd", at(0), severity="none")),
            # 2. inventory-api + proxy go down -> 1 correlated incident rooted at inventory-api.
            lambda r: (r.clock.advance(20),
                       r.send(http_down("moni-proxy", "fp-ng1", at(30)),
                              http_down("inventory-api", "fp-pod1", at(30)))),
            # 3. Watermark locks root & impact, queuing edit.
            lambda r: (r.clock.advance(35), r.engine.tick()),
            # 4. Coalesced watermark edit flushes.
            lambda r: (r.clock.advance(5), r.engine.tick()),
            # 5. inventory-api recovers 4s before proxy (recovery stagger: proxy gets 30s grace).
            lambda r: (r.clock.advance(20),
                       r.send(http_down("inventory-api", "fp-pod1", at(30))
                              | {"status": "resolved", "ends_at": at(90)})),
            # 6. proxy clears 4s later + tick flushes RESOLVED without opening a ghost card.
            lambda r: (r.clock.advance(4),
                       r.send(http_down("moni-proxy", "fp-ng1", at(30))
                              | {"status": "resolved", "ends_at": at(94)}),
                       r.clock.advance(4), r.engine.tick()),
            # 7. PostgreSQL dies -> HTTP 500, nothing stored, nothing sent (CLN-02).
            lambda r: (r.clock.advance(10),
                       self._with_db_down(r, lambda: r.send(http_down("moni-proxy", "fp-ng2", at(108))))),
            # 8. PostgreSQL still dead -> the resend and the symptom answer 500 as well.
            lambda r: (r.clock.advance(5),
                       self._with_db_down(r, lambda: (
                           r.send(http_down("moni-proxy", "fp-ng2", at(108))),
                           r.send(http_down("inventory-api", "fp-pod2", at(110))),
                       ))),
            # 9. PostgreSQL recovers -> Alertmanager resends both alerts: one card.
            lambda r: (r.clock.advance(10),
                       r.send(http_down("moni-proxy", "fp-ng2", at(108)),
                              http_down("inventory-api", "fp-pod2", at(110))),
                       r.engine.tick()),
            # 10. Second outage resolves.
            lambda r: (r.clock.advance(15),
                       r.send(http_down("moni-proxy", "fp-ng2", at(108))
                              | {"status": "resolved", "ends_at": at(138)},
                              http_down("inventory-api", "fp-pod2", at(110))
                              | {"status": "resolved", "ends_at": at(138)})),
            # 11. Flush RESOLVED edit of 2nd cycle (3 transitions on moni-proxy now recorded).
            lambda r: (r.clock.advance(5), r.engine.tick()),
            # 12. 3rd outage within 10m -> its own card (no Engine-side dampening, CLN-01).
            lambda r: (r.clock.advance(15), r.send(http_down("moni-proxy", "fp-ng3", at(158)))),
            # 13. 3rd outage resolves + flushes.
            lambda r: (r.clock.advance(15),
                       r.send(http_down("moni-proxy", "fp-ng3", at(158))
                              | {"status": "resolved", "ends_at": at(173)}),
                       r.clock.advance(5), r.engine.tick()),
            # 14. Switch to flat DAG; warning outage on workload-vm2 opens a warning card.
            lambda r: (self._set_dag(r, flat), r.clock.advance(15),
                       r.send(alert("ContainerDown", "fp-ctr", at(193), severity="warning",
                                    host="workload-vm2",
                                    container_label_com_docker_compose_service="proxy",
                                    moni_state="down"))),
            # 15. Escalate to critical (rings reply once), then upgrade DAG to vm2_topology().
            lambda r: (r.clock.advance(10),
                       r.send(http_down("moni-proxy", "fp-ng4", at(203))),
                       self._set_dag(r, vm2), r.clock.advance(5), r.engine.refresh()),
            # 16. Final flush of superseded & active cards.
            lambda r: (r.clock.advance(6), r.engine.tick()),
        ]

        for idx, step_fn in enumerate(steps, start=1):
            step_fn(rig)
            if idx in restart_after_steps:
                rig = self._restart_rig(rig)

        incidents_summary = [
            (
                inc["id"], inc["root_cause"], inc["dag_version"], inc["status"],
                inc["severity"], inc["t0"], inc["root_locked_at"], inc["impact_locked_at"],
                inc["stabilized_by_timeout"], inc["blast_radius"],
                inc["resolved_at"],
            )
            for inc in rig.incidents()
        ]
        cards, replies = _telegram_final_state(rig.tg)
        send_count = len(rig.tg.of("send"))
        reply_count = len(rig.tg.of("reply"))
        return len(steps), incidents_summary, cards, replies, send_count, reply_count

    @staticmethod
    def _with_db_down(rig: Rig, fn):
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            return fn()

    @staticmethod
    def _set_dag(rig: Rig, dag):
        rig.engine.dag = dag
        rig.engine._dag_saved = False

    def test_restart_after_any_step_k_produces_identical_incidents_and_telegram_state(self):
        n_steps, base_inc, base_cards, base_replies, base_sends, base_reply_cnt = self._run_scenario(set())
        self.assertGreaterEqual(n_steps, 15)
        self.assertGreaterEqual(base_reply_cnt, 1, "scenario must exercise CRITICAL escalation reply")

        for k in range(1, n_steps + 1):
            with self.subTest(restart_after_step=k):
                _, inc, cards, replies, sends, reply_cnt = self._run_scenario({k})
                self.assertEqual(inc, base_inc, f"incidents diverged when restarted after step {k}")
                self.assertEqual(set(cards), set(base_cards), f"message set diverged after step {k}")
                self.assertEqual(cards, base_cards, f"final card texts diverged after step {k}")
                self.assertEqual(replies, base_replies, f"CRITICAL replies diverged after step {k}")
                self.assertEqual(sends, base_sends, f"sendMessage count diverged after step {k}")
                self.assertEqual(reply_cnt, base_reply_cnt, f"reply count diverged after step {k}")

        with self.subTest(restart_after_step="ALL"):
            _, inc, cards, replies, sends, reply_cnt = self._run_scenario(set(range(1, n_steps + 1)))
            self.assertEqual(inc, base_inc)
            self.assertEqual(cards, base_cards)
            self.assertEqual(replies, base_replies)
            self.assertEqual(sends, base_sends)
            self.assertEqual(reply_cnt, base_reply_cnt)


class CloudVpnPipelineTests(unittest.TestCase):
    """CLN-03: a node seen only through vpn-tunnel is UNKNOWN, never DOWN, while
    VpnTunnelDown fires; it rides on the tunnel's incident."""

    @staticmethod
    def _cloud_dag():
        return dagmod.load_topology({"nodes": [
            {"id": "vpn-tunnel", "kind": "tunnel"},
            {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
            {"id": "workload-vm2", "kind": "vm"},
        ]})

    def test_vpn_cut_makes_cloud_node_unknown_under_the_tunnel_incident(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(30), node="vpn-tunnel", moni_state="down"))
        rig.send(alert("HostDown", "fp-cld-icmp", at(30), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1, "no separate cloud-workload card")
        self.assertEqual(incidents[0]["root_cause"], "vpn-tunnel")
        self.assertEqual(incidents[0]["blast_radius"]["unknown"], ["cloud-workload"])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], [])
        rig.clock.advance(4)
        rig.engine.tick()
        self.assertEqual(len(rig.tg.of("send")), 1)
        text = rig.tg.of("edit")[-1][2]
        self.assertIn("gốc: vpn-tunnel", text)
        self.assertIn("UNKNOWN: cloud-workload", text)
        self.assertNotIn("gốc: cloud-workload", text)

    def test_cloud_down_while_vpn_up_opens_cloud_workload_incident(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("HostDown", "fp-cld-icmp", at(30), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "cloud-workload")
        self.assertIn("gốc: cloud-workload", rig.tg.of("send")[0][2])

    def test_cloud_incident_folds_into_the_tunnel_when_vpn_drops_later(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("HostDown", "fp-cld-icmp", at(30), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        rig.clock.advance(15)
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(45), node="vpn-tunnel", moni_state="down"))
        rig.clock.advance(4)
        rig.engine.tick()
        open_ = [i for i in rig.incidents() if i["status"] != "RESOLVED"]
        self.assertEqual([i["root_cause"] for i in open_], ["vpn-tunnel"])
        self.assertEqual(open_[0]["blast_radius"]["unknown"], ["cloud-workload"])

    def test_vpn_cut_treats_pathless_episode_as_unknown_conservatively(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(30), node="vpn-tunnel", moni_state="down"))
        rig.send(alert("HostDown", "fp-cld-nopath", at(30), host="cloud-workload",
                       severity="critical", moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["root_cause"], "vpn-tunnel")
        self.assertEqual(incidents[0]["blast_radius"]["unknown"], ["cloud-workload"])

    def test_vpn_cut_plus_public_probe_down_keeps_cloud_workload_down(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(30), node="vpn-tunnel", moni_state="down"))
        rig.send(alert("HostDown", "fp-cld-ts", at(30), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        rig.send(alert("ServiceHttpDown", "fp-cld-pub", at(30), host="cloud-workload",
                       path="public", severity="critical", moni_state="down"))
        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] != "RESOLVED")
        self.assertEqual(open_roots, ["cloud-workload", "vpn-tunnel"])

    def test_vpn_cut_plus_cloudwatch_public_api_down_keeps_cloud_workload_down(self):
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(30), node="vpn-tunnel", moni_state="down"))
        rig.send(alert("ExporterDown", "fp-cld-exp", at(30), host="cloud-workload",
                       path="tailscale", severity="warning", moni_state="unknown"))
        # Real CloudWatch alert: carries dimension_InstanceId + node=cloud-workload + path=public_api (no host label)
        rig.send(alert("CloudVmStatusCheckFailed", "fp-cw-status", at(30),
                       dimension_InstanceId="i-0123456789abcdef0",
                       node="cloud-workload", path="public_api",
                       severity="critical", moni_state="down"))
        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] != "RESOLVED")
        self.assertEqual(open_roots, ["cloud-workload", "vpn-tunnel"])


class ReadinessAndLockTests(unittest.TestCase):
    """PR 1 (FIX): moni_engine_ready flips to 0 on DB errors and Telegram runs outside Engine._lock."""

    def test_ready_metric_drops_to_zero_on_db_error_and_recovers(self):
        rig = Rig(self)
        self.assertIn("moni_engine_ready 1", rig.metrics.render())
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            _, code = rig.send(alert("HostDown", "fp-db", at(30), host="dc01-srv01"))
        self.assertEqual(code, 500)
        self.assertIn("moni_engine_ready 0", rig.metrics.render())

        _, code = rig.send(alert("HostDown", "fp-db", at(30), host="dc01-srv01"))
        self.assertEqual(code, 200)
        self.assertIn("moni_engine_ready 1", rig.metrics.render())

    def test_telegram_send_runs_outside_engine_lock(self):
        import threading
        rig = Rig(self)
        can_acquire_from_other_thread = []
        orig_send = rig.tg.send

        def spy_send(*args, **kwargs):
            acquired = []

            def probe():
                ok = rig.engine._lock.acquire(blocking=False)
                if ok:
                    rig.engine._lock.release()
                acquired.append(ok)

            t = threading.Thread(target=probe)
            t.start()
            t.join(timeout=2)
            can_acquire_from_other_thread.extend(acquired)
            return orig_send(*args, **kwargs)

        rig.tg.send = spy_send
        rig.send(alert("HostDown", "fp-lock", at(30), severity="warning", host="dc01-srv01"))
        rig.clock.advance(5)
        rig.send(alert("HostDown", "fp-lock-2", at(35), severity="critical", host="dc01-srv01"))
        self.assertEqual(can_acquire_from_other_thread, [True, True])

    def test_concurrent_refresh_during_inflight_telegram_send_does_not_duplicate_card(self):
        import threading
        rig = Rig(self)
        orig_send = rig.tg.send
        hooked = False

        def slow_send(*args, **kwargs):
            nonlocal hooked
            if not hooked:
                hooked = True
                t = threading.Thread(target=rig.engine.refresh)
                t.start()
                t.join(timeout=2)
            return orig_send(*args, **kwargs)

        rig.tg.send = slow_send
        rig.send(alert("ServiceSloFastBurn", "fp-slo", at(30),
                       service="inventory-api", severity="critical", moni_state="anomaly"))
        self.assertEqual(rig.engine.notifier.sent, 1)


def shop_hybrid_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres"]},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "payment-mock", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "catalog-api", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db"]},
        {"id": "order-api", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db", "catalog-api", "payment-mock"]},
    ]})


class AnomalyParentChildChainTests(unittest.TestCase):
    """ENG-01: parent-child anomaly correlation within ANOMALY_CHAIN_WINDOW (180 s)."""

    def test_catalog_slow_then_order_slow_after_60s_folds_into_one_catalog_card(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("HttpLatencyAnomaly", "fp-cat-lat", at(0),
                       service="catalog-api", severity="warning", moni_state="anomaly"))
        rig.clock.advance(60)
        rig.send(alert("HttpLatencyAnomaly", "fp-ord-lat", at(60),
                       service="order-api", severity="warning", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:catalog-api"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        rig.clock.advance(5)
        rig.engine.tick()
        latest_card = rig.tg.calls[-1][2]
        self.assertIn("HttpLatencyAnomaly@catalog-api", latest_card)
        self.assertIn("HttpLatencyAnomaly@order-api", latest_card)

    def test_payment_5xx_then_order_slo_burn_folds_into_one_payment_card(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("ServiceSloFastBurn", "fp-pay-slo", at(0),
                       service="payment-mock", severity="critical", moni_state="anomaly"))
        rig.clock.advance(45)
        rig.send(alert("ServiceSloFastBurn", "fp-ord-slo", at(45),
                       service="order-api", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:payment-mock"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_order_slow_before_catalog_slow_does_not_reverse_merge(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("HttpLatencyAnomaly", "fp-ord-first", at(0),
                       service="order-api", severity="warning", moni_state="anomaly"))
        rig.clock.advance(60)
        rig.send(alert("HttpLatencyAnomaly", "fp-cat-later", at(60),
                       service="catalog-api", severity="warning", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:catalog-api", "anomaly:order-api"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_order_burn_15s_before_payment_burn_relocates_into_one_payment_card(self):
        # payment-fault: both rules use `for: 2m`; order may cross one evaluation
        # (15 s) earlier and already have its own card when payment lands.
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("ServiceSloFastBurn", "fp-ord-early", at(0),
                       service="order-api", severity="critical", moni_state="anomaly"))
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:order-api"])
        rig.clock.advance(15)
        rig.send(alert("ServiceSloFastBurn", "fp-pay-late", at(15),
                       service="payment-mock", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:payment-mock"])
        self.assertEqual(len(rig.tg.of("send")), 1, "the order card is moved, not duplicated")
        rig.clock.advance(5)
        rig.engine.tick()
        latest_card = rig.tg.calls[-1][2]
        self.assertIn("ServiceSloFastBurn@payment-mock", latest_card)
        self.assertIn("ServiceSloFastBurn@order-api", latest_card)

    def test_order_15s_earlier_in_same_batch_folds_into_one_payment_card(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.clock.advance(15)
        rig.send(alert("ServiceSloFastBurn", "fp-ord-batch", at(0),
                       service="order-api", severity="critical", moni_state="anomaly"),
                 alert("ServiceSloFastBurn", "fp-pay-batch", at(15),
                       service="payment-mock", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:payment-mock"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_child_earlier_than_skew_does_not_fold(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("ServiceSloFastBurn", "fp-ord-tooearly", at(0),
                       service="order-api", severity="critical", moni_state="anomaly"))
        rig.clock.advance(45)
        rig.send(alert("ServiceSloFastBurn", "fp-pay-toolate", at(45),
                       service="payment-mock", severity="critical", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:order-api", "anomaly:payment-mock"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_two_anomalies_10_minutes_apart_open_two_separate_cards(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(alert("HttpLatencyAnomaly", "fp-cat-t0", at(0),
                       service="catalog-api", severity="warning", moni_state="anomaly"))
        rig.clock.advance(600)
        rig.send(alert("HttpLatencyAnomaly", "fp-ord-t600", at(600),
                       service="order-api", severity="warning", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:catalog-api", "anomaly:order-api"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_parent_anomaly_resolving_first_splits_child_into_its_own_card_next_round(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        cat_a = alert("HttpLatencyAnomaly", "fp-cat-split", at(0),
                      service="catalog-api", severity="warning", moni_state="anomaly")
        ord_a = alert("HttpLatencyAnomaly", "fp-ord-split", at(60),
                      service="order-api", severity="warning", moni_state="anomaly")
        rig.send(cat_a)
        rig.clock.advance(60)
        rig.send(ord_a)
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:catalog-api"])

        # Parent catalog-api anomaly resolves at t=240 while order-api anomaly keeps firing
        rig.clock.advance(180)
        rig.send(resolved(cat_a, at(240)))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:order-api"])
        self.assertEqual(len(rig.tg.of("send")), 2, "child splits out onto its own card without being lost")



class UnmappedServiceLabelTests(unittest.TestCase):
    """Lab 10/12, cards #5/#6: service="cloud-inventory-api" (not in the DAG) fell back to
    host=cloud-workload, so one stale service alert became "cloud-workload DOWN" with
    all 3 shop services IMPACTED."""

    def test_down_alert_with_service_not_in_dag_gets_topology_mismatch_card_not_host_down(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        with self.assertLogs("webhook", level="WARNING") as logs:
            rig.send(alert("ServiceDown", "fp-stale", at(0), severity="critical",
                           host="cloud-workload", service="cloud-inventory-api", moni_state="down"))
        self.assertTrue(any("cloud-inventory-api" in line and "DAG" in line for line in logs.output))

        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["alert:fp-stale"])
        self.assertEqual(incidents[0]["blast_radius"], {}, "no fake blast radius")
        text = rig.tg.of("send")[0][2]
        self.assertIn("Không khớp topology", text)
        for sibling in ("cloud-workload", "catalog-api", "order-api", "payment-mock"):
            self.assertNotIn(sibling, text)

        # An anomaly on the same unmapped service is placed at the service, not its host node.
        rig.send(alert("HttpLatencyAnomaly", "fp-stale-lat", at(0), severity="warning",
                       host="cloud-workload", service="cloud-inventory-api", moni_state="anomaly"))
        roots = sorted(i["root_cause"] for i in rig.incidents())
        self.assertEqual(roots, ["alert:fp-stale", "anomaly:cloud-inventory-api"])

    def test_mapped_service_and_host_only_alerts_still_resolve_to_their_dag_nodes(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        self.assertEqual(rig.engine.node_of({"service": "catalog-api", "host": "cloud-workload"}), "catalog-api")
        self.assertEqual(rig.engine.node_of({"service": "postgres", "host": "workload-vm2"}), "workload-db")
        self.assertEqual(rig.engine.node_of({"host": "cloud-workload"}), "cloud-workload")
        self.assertEqual(rig.engine.node_of({"node": "vpn-tunnel", "service": "nope"}), "vpn-tunnel")
        self.assertIsNone(rig.engine.node_of({"service": "cloud-inventory-api", "host": "cloud-workload"}))

        rig.send(alert("ServiceDown", "fp-cat", at(0), severity="critical",
                       host="cloud-workload", service="catalog-api", moni_state="down"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["catalog-api"])
        self.assertNotIn("Không khớp topology", rig.tg.of("send")[0][2])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()


def shop_backup_topology():
    """shop_hybrid_topology plus the pg-backup job of VM2 (inventory.example.yml)."""
    return dagmod.load_topology({"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres"]},
        {"id": "pg-backup", "kind": "service", "depends_on": ["workload-vm2", "workload-db"]},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "payment-mock", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "catalog-api", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db"]},
        {"id": "order-api", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db", "catalog-api", "payment-mock"]},
    ]})


def slo(name, fingerprint, starts, service):
    return alert(name, fingerprint, starts, severity="critical", host="cloud-workload",
                 service=service, moni_state="anomaly")


def shop_http_down(service, fingerprint, starts):
    return alert("ServiceHttpDown", fingerprint, starts, severity="critical",
                 host="cloud-workload", service=service, job="http", moni_state="down")


def pg_down(starts):
    return alert("WorkloadDatabaseDown", "fp-pg-down", starts, severity="critical",
                 host="workload-vm2", service="postgres", job="postgres", moni_state="down")


def pg_container_down(starts):
    return alert("ContainerDown", "fp-pg-ctr", starts, severity="critical", host="workload-vm2",
                 container_label_com_docker_compose_project="moni-workload",
                 container_label_com_docker_compose_service="postgres", moni_state="down")


def backup_stale(starts):
    return alert("BackupStale", "fp-backup-stale", starts, severity="warning",
                 host="workload-vm2", service="pg-backup", job="node", moni_state="anomaly")


class EpisodeOwnershipTests(unittest.TestCase):
    """ENG-05/06 + F1 (lab 11/12, incidents #27/#32/#33): each firing episode belongs to
    exactly one open incident, and re-rooting an unlocked incident never announces a
    replacement."""

    def assert_one_open_owner(self, rig, step):
        """T3: no episode is linked to more than one open incident."""
        conn = store.connect(rig.db)
        try:
            rows = conn.execute(
                "SELECT ie.episode_id, COUNT(*) FROM incident_episodes ie"
                " JOIN incidents i ON i.id = ie.incident_id"
                " WHERE i.status = 'open' GROUP BY ie.episode_id HAVING COUNT(*) > 1").fetchall()
        finally:
            conn.close()
        self.assertEqual(rows, [], f"{step}: episode thuộc >1 sự cố đang mở")

    def episode_id(self, rig, fingerprint, starts):
        conn = store.connect(rig.db)
        try:
            row = conn.execute("SELECT id FROM episodes WHERE fingerprint = ? AND starts_at = ?",
                               (fingerprint, starts)).fetchone()
        finally:
            conn.close()
        self.assertIsNotNone(row, f"episode {fingerprint}@{starts}")
        return row[0]

    def owners(self, rig, episode_id):
        return sorted(i["root_cause"] for i in rig.incidents()
                      if i["status"] == "open" and episode_id in dict(rig.links(i["id"])))

    def assert_no_replacement_notice(self, rig):
        texts = [call[2] for call in rig.tg.calls if len(call) > 2 and isinstance(call[2], str)]
        self.assertFalse([t for t in texts if "được thay thế" in t], "không gửi thông báo 'thay thế'")

    def open_slo_cards(self, rig, step):
        """SLO Fast+Slow burn at catalog and order (t=0); Fast resolves at t=600, Slow keeps firing."""
        fast_cat = slo("ServiceSloFastBurn", "fp-cat-fast", at(0), "catalog-api")
        fast_ord = slo("ServiceSloFastBurn", "fp-ord-fast", at(0), "order-api")
        rig.send(fast_cat, slo("ServiceSloSlowBurn", "fp-cat-slow", at(0), "catalog-api"),
                 fast_ord, slo("ServiceSloSlowBurn", "fp-ord-slow", at(0), "order-api"))
        step(rig, "SLO burn t=0")
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:catalog-api"])
        rig.clock.advance(570)
        rig.send(resolved(fast_cat, at(600)), resolved(fast_ord, at(600)))
        step(rig, "FastBurn resolved t=600")

    def test_t1_db_down_during_old_slo_burn_takes_only_new_episodes(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        self.open_slo_cards(rig, self.assert_one_open_owner)
        old_card = next(i for i in rig.incidents() if i["status"] == "open")

        rig.clock.advance(960)  # t=1560: +26 min
        rig.send(shop_http_down("order-api", "fp-ord-http", at(1560)),
                 shop_http_down("catalog-api", "fp-cat-http", at(1560)),
                 pg_down(at(1560)), pg_container_down(at(1560)),
                 slo("ServiceSloFastBurn", "fp-cat-fast", at(1565), "catalog-api"),
                 slo("ServiceSloFastBurn", "fp-ord-fast", at(1580), "order-api"))
        self.assert_one_open_owner(rig, "DB down t=1560")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assert_one_open_owner(rig, "tick t=1590")

        down = [i for i in rig.incidents() if i["status"] == "open" and i["root_cause"] == "workload-db"]
        self.assertEqual(len(down), 1, "1 sự cố gốc workload-db")
        db_links = dict(rig.links(down[0]["id"]))
        for fp, starts in (("fp-cat-fast", at(1565)), ("fp-ord-fast", at(1580))):
            eid = self.episode_id(rig, fp, starts)
            self.assertEqual(db_links.get(eid), "symptom", f"FastBurn mới {fp} là triệu chứng của DB")
            self.assertEqual(self.owners(rig, eid), ["workload-db"])
        for fp in ("fp-cat-slow", "fp-ord-slow"):
            eid = self.episode_id(rig, fp, at(0))
            self.assertEqual(self.owners(rig, eid), ["anomaly:catalog-api"],
                             f"SlowBurn cũ {fp} ở lại thẻ anomaly cũ")
        self.assertEqual(rig.incident(old_card["id"])["status"], "open")
        self.assert_no_replacement_notice(rig)

    def test_t2_unlocked_rerooting_order_catalog_db_is_one_incident_without_notice(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        self.open_slo_cards(rig, self.assert_one_open_owner)
        rig.clock.advance(960)
        rig.send(shop_http_down("order-api", "fp-ord-http", at(1560)))
        self.assert_one_open_owner(rig, "order HTTP down")
        rig.clock.advance(5)
        rig.send(shop_http_down("catalog-api", "fp-cat-http", at(1565)))
        self.assert_one_open_owner(rig, "catalog HTTP down")
        rig.clock.advance(5)
        rig.send(pg_down(at(1570)))
        self.assert_one_open_owner(rig, "DB down")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assert_one_open_owner(rig, "tick")

        down = [i for i in rig.incidents()
                if not i["root_cause"].startswith("anomaly:") and i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in down], ["workload-db"])
        self.assertEqual(len([i for i in rig.incidents()
                              if not i["root_cause"].startswith("anomaly:")]), 1,
                         "dời gốc tại chỗ, không mở sự cố thứ hai")
        self.assert_no_replacement_notice(rig)

    def test_t2b_rerooting_without_anomaly_cards_sends_no_replacement(self):
        rig = Rig(self, dag=shop_hybrid_topology())
        rig.send(shop_http_down("order-api", "fp-ord-http", at(0)))
        self.assert_one_open_owner(rig, "order")
        rig.clock.advance(5)
        rig.send(shop_http_down("catalog-api", "fp-cat-http", at(5)))
        self.assert_one_open_owner(rig, "catalog")
        rig.clock.advance(5)
        rig.send(pg_down(at(10)))
        self.assert_one_open_owner(rig, "db")
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["workload-db"])
        self.assert_no_replacement_notice(rig)

    def test_t4_backup_stale_during_db_down_is_symptom_of_db_incident(self):
        rig = Rig(self, dag=shop_backup_topology())
        rig.send(pg_down(at(0)))
        rig.clock.advance(360)
        rig.send(backup_stale(at(360)))
        self.assert_one_open_owner(rig, "BackupStale")
        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["workload-db"])
        eid = self.episode_id(rig, "fp-backup-stale", at(360))
        self.assertEqual(dict(rig.links(open_incs[0]["id"])).get(eid), "symptom")

    def test_t5_backup_stale_alone_opens_anomaly_card_at_pg_backup(self):
        rig = Rig(self, dag=shop_backup_topology())
        rig.send(backup_stale(at(0)))
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:pg-backup"])
        self.assertIn("pg-backup", rig.tg.of("send")[0][2])


class RecoveryPhaseTests(unittest.TestCase):
    """ENG-07 (lab 11/12, incidents #35-#39): one DB outage is one incident and one card,
    including the consequences that keep firing after the root is healthy again."""

    def run_for(self, rig, seconds, step=15):
        for _ in range(int(seconds // step)):
            rig.clock.advance(step)
            rig.engine.tick()
            EpisodeOwnershipTests.assert_one_open_owner(self, rig, f"tick {rig.clock.now()}")

    def assert_no_replacement_notice(self, rig):
        texts = [call[2] for call in rig.tg.calls if len(call) > 2 and isinstance(call[2], str)]
        self.assertFalse([t for t in texts if "được thay thế" in t], "không gửi '↪ được thay thế'")

    def db_outage(self, rig):
        """t=0 DB down; t=60 FastBurn catalog/order; t=360 BackupStale; t=600 root back."""
        self.pg = pg_down(at(0))
        self.ctr = pg_container_down(at(0))
        self.http_cat = shop_http_down("catalog-api", "fp-cat-http", at(0))
        self.http_ord = shop_http_down("order-api", "fp-ord-http", at(0))
        self.fast_cat = slo("ServiceSloFastBurn", "fp-cat-fast", at(60), "catalog-api")
        self.fast_ord = slo("ServiceSloFastBurn", "fp-ord-fast", at(60), "order-api")
        self.backup = backup_stale(at(360))
        rig.send(self.pg, self.ctr, self.http_cat, self.http_ord)
        self.run_for(rig, 60)
        rig.send(self.fast_cat, self.fast_ord)
        self.run_for(rig, 300)
        rig.send(self.backup)
        self.run_for(rig, 240)
        incs = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incs], ["workload-db"])
        self.assertIsNotNone(incs[0]["root_locked_at"], "gốc đã khoá trước khi hồi phục")
        self.assertEqual(incs[0]["status"], "open")
        self.assertIsNone(incs[0].get("recovering_since", None), "đang sập: chưa hồi phục")
        self.states = ["open"]
        rig.send(resolved(self.pg, at(600)), resolved(self.ctr, at(600)),
                 resolved(self.http_cat, at(600)), resolved(self.http_ord, at(600)))
        return incs[0]["id"]

    def test_t6_db_outage_tail_stays_on_one_incident(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        states = self.states

        def state():
            inc = rig.incident(inc_id)
            s = "resolved" if inc["status"] == "resolved" else (
                "recovering" if inc.get("recovering_since") else "open")
            if not states or states[-1] != s:
                states.append(s)

        state()
        self.run_for(rig, 120)  # t=720
        state()
        rig.send(resolved(self.fast_cat, at(720)))
        self.run_for(rig, 30)
        rig.send(resolved(self.backup, at(750)))
        self.run_for(rig, 150)  # t=900
        rig.send(resolved(self.fast_ord, at(900)))
        self.run_for(rig, 60)   # t=960
        state()
        slow_cat = slo("ServiceSloSlowBurn", "fp-cat-slow", at(960), "catalog-api")
        slow_ord = slo("ServiceSloSlowBurn", "fp-ord-slow", at(960), "order-api")
        rig.send(slow_cat, slow_ord)
        self.run_for(rig, 60)
        state()

        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "không có sự cố id mới")
        links = dict(rig.links(inc_id))
        for fp in ("fp-cat-slow", "fp-ord-slow"):
            eid = EpisodeOwnershipTests.episode_id(self, rig, fp, at(960))
            self.assertEqual(links.get(eid), "symptom", f"{fp} là hệ quả của sự cố DB")
        rig.send(resolved(slow_cat, at(1100)), resolved(slow_ord, at(1100)))
        self.run_for(rig, 30)
        state()
        self.assertEqual(states[:2], ["open", "recovering"])
        self.assertEqual(states[-1], "resolved")
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id])
        self.assertEqual(len(rig.tg.of("send")), 1, "1 tin Telegram, chỉ sửa tại chỗ")
        self.assert_no_replacement_notice(rig)

    def test_t7_hold_expires_then_residual_never_opens_a_card(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        rig.send(resolved(self.fast_cat, at(600)), resolved(self.fast_ord, at(600)),
                 resolved(self.backup, at(600)))
        slow_cat = slo("ServiceSloSlowBurn", "fp-cat-slow", at(615), "catalog-api")
        rig.clock.advance(15)
        rig.send(slow_cat)
        self.run_for(rig, 1200)  # t=1815 > 600 + 900
        inc = rig.incident(inc_id)
        self.assertEqual(inc["status"], "resolved", "đóng theo hết giờ giữ (b)")
        self.assertIsNotNone(inc.get("recovering_since"))
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "residual không mở thẻ mới")
        last = rig.tg.calls[-1][2]
        self.assertIn("Hệ quả còn đang tự hết", last)
        self.assertIn("ServiceSloSlowBurn@catalog-api", last)

        rig.send(resolved(slow_cat, at(1815)))
        self.run_for(rig, 30)
        rig.send(slo("ServiceSloSlowBurn", "fp-cat-slow", at(1860), "catalog-api"))
        self.run_for(rig, 30)
        new = [i for i in rig.incidents() if i["id"] != inc_id]
        self.assertEqual([i["root_cause"] for i in new], ["anomaly:catalog-api"],
                         "SlowBurn mới (starts_at mới) ra thẻ bình thường")

    def test_t8_root_fails_again_while_recovering_returns_same_incident_to_red(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        self.run_for(rig, 120)
        self.assertIsNotNone(rig.incident(inc_id).get("recovering_since"))
        rig.send(pg_down(at(720)))
        self.run_for(rig, 30)
        inc = rig.incident(inc_id)
        self.assertEqual(inc["status"], "open")
        self.assertIsNone(inc.get("recovering_since"), "về 🔴")
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "không mở sự cố mới")
        self.assertIn("🔴", rig.tg.calls[-1][2])

    def test_t9_anomaly_outside_blast_radius_gets_its_own_card(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        self.run_for(rig, 60)
        rig.send(slo("ServiceSloFastBurn", "fp-pay-fast", at(660), "payment-mock"))
        self.run_for(rig, 30)
        others = [i["root_cause"] for i in rig.incidents() if i["id"] != inc_id]
        self.assertEqual(others, ["anomaly:payment-mock"])

    def test_t10_dag_version_change_still_supersedes(self):
        flat = dagmod.load_topology({"nodes": [{"id": "workload-vm2", "kind": "vm", "aliases": ["moni-proxy"]}]})
        rig = Rig(self, dag=flat)
        rig.send(http_down("moni-proxy", "fp-proxy", at(0)))
        old = rig.incidents()[0]
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock, dag=vm2_topology())
        again.clock.advance(30)
        again.engine.refresh()
        again.clock.advance(5)
        again.engine.tick()
        roots = {i["root_cause"]: i for i in again.incidents()}
        last_edit = [c for c in again.tg.of("edit") if c[1] == again.notification(old["id"])[0]][-1][2]
        self.assertIn(f"được thay thế bởi sự cố #{roots['moni-proxy']['id']}", last_edit)

    def test_t11_restart_while_recovering_keeps_the_state(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        self.run_for(rig, 60)
        since = rig.incident(inc_id).get("recovering_since")
        self.assertIsNotNone(since)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock, dag=shop_backup_topology())
        self.run_for(again, 30)
        self.assertEqual(again.incident(inc_id).get("recovering_since"), since)
        again.send(resolved(self.fast_cat, at(720)), resolved(self.fast_ord, at(720)))
        again.send(slo("ServiceSloSlowBurn", "fp-cat-slow", at(735), "catalog-api"))
        self.run_for(again, 30)
        self.assertEqual([i["id"] for i in again.incidents()], [inc_id])
        self.assertEqual(len(again.tg.of("send")), 1)


class RecoveryTransitionRoundTests(unittest.TestCase):
    """Lab 11/12 (#39, #40): in the round where the DOWN root clears, the incident has
    no recovering_since yet; its anomaly episodes must not slide to an open anomaly card."""

    def check(self, rig, card_id, fast_ids, step):
        EpisodeOwnershipTests.assert_one_open_owner(self, rig, step)
        for eid in fast_ids:
            self.assertEqual(EpisodeOwnershipTests.owners(self, rig, eid), ["workload-db"],
                             f"{step}: FastBurn ở lại sự cố DB")
        card = rig.incident(card_id)
        self.assertEqual(card["severity"], "warning", f"{step}: thẻ anomaly cũ không đổi severity")
        self.assertNotIn(eid, dict(rig.links(card_id)))

    def test_t12_transition_round_keeps_fastburn_on_recovering_db_incident(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        slow = alert("ServiceSloSlowBurn", "fp-cat-slow", at(0), severity="warning",
                     host="cloud-workload", service="catalog-api", moni_state="anomaly")
        rig.send(slow)
        RecoveryPhaseTests.run_for(self, rig, 120)
        card = rig.incidents()[0]
        self.assertEqual(card["root_cause"], "anomaly:catalog-api")
        self.assertIsNotNone(rig.incident(card["id"])["root_locked_at"], "thẻ anomaly cũ đã khoá gốc")

        pg, h_cat, h_ord = (pg_down(at(120)), shop_http_down("catalog-api", "fp-cat-http", at(120)),
                            shop_http_down("order-api", "fp-ord-http", at(120)))
        rig.send(pg, h_cat, h_ord)
        RecoveryPhaseTests.run_for(self, rig, 60)
        rig.send(slo("ServiceSloFastBurn", "fp-cat-fast", at(180), "catalog-api"),
                 slo("ServiceSloFastBurn", "fp-ord-fast", at(180), "order-api"))
        fast_ids = [EpisodeOwnershipTests.episode_id(self, rig, fp, at(180))
                    for fp in ("fp-cat-fast", "fp-ord-fast")]
        self.check(rig, card["id"], fast_ids, "FastBurn mới")
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
            self.check(rig, card["id"], fast_ids, f"tick {rig.clock.now()}")
        db = next(i for i in rig.incidents() if i["root_cause"] == "workload-db")
        self.assertIsNotNone(db["root_locked_at"], "gốc DB đã khoá")

        rig.clock.advance(15)
        rig.send(resolved(pg, at(315)), resolved(h_cat, at(315)), resolved(h_ord, at(315)))
        self.check(rig, card["id"], fast_ids, "vòng chuyển tiếp")
        self.assertIsNotNone(rig.incident(db["id"]).get("recovering_since"))
        for _ in range(4):
            rig.clock.advance(15)
            rig.engine.tick()
            self.check(rig, card["id"], fast_ids, f"hồi phục {rig.clock.now()}")
        self.assertFalse([c for c in rig.tg.calls if len(c) > 2 and "tăng lên CRITICAL" in str(c[2])
                          and f"#{card['id']} " in str(c[2])], "thẻ anomaly cũ không bị nâng CRITICAL")


def gpu_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "gpu-0", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["gpu-sim"]},
    ]})


def gpu_alert(name, fingerprint, starts, state, severity="critical"):
    return alert(name, fingerprint, starts, severity=severity, host="workload-vm2",
                 service="gpu-0", job="gpu", moni_state=state)


class ReopenScopeTests(unittest.TestCase):
    """ENG-10 (lab 11/12, incident #47): a new signal on the root node itself is a new
    incident; only the same signal flapping reopens the old one, and a reopen rings."""

    run_for = RecoveryPhaseTests.run_for

    def replies(self, rig):
        return rig.tg.of("reply")

    def close_gpu_lost(self, rig, with_overheat=False):
        self.lost = gpu_alert("GpuLost", "fp-gpu-lost", at(0), "down")
        rig.send(self.lost)
        self.run_for(rig, 60)
        if with_overheat:
            self.heat = gpu_alert("GpuOverheat", "fp-gpu-heat", at(60), "anomaly", "warning")
            rig.send(self.heat)
            self.run_for(rig, 60)
        incs = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incs], ["gpu-0"])
        inc_id = incs[0]["id"]
        if with_overheat:
            eid = EpisodeOwnershipTests.episode_id(self, rig, "fp-gpu-heat", at(60))
            self.assertIn(eid, dict(rig.links(inc_id)), "GpuOverheat nằm trong sự cố A")
        done = [resolved(self.lost, at(600))] + ([resolved(self.heat, at(600))] if with_overheat else [])
        rig.clock.advance(600 - (rig.clock.now() - parse_time(at(0))))
        rig.send(*done)
        self.run_for(rig, 120)
        self.assertEqual(rig.incident(inc_id)["status"], "resolved")
        return inc_id

    def test_t13_new_signal_on_closed_root_opens_a_new_incident(self):
        rig = Rig(self, dag=gpu_topology(), clock=SimulatedClock(at(0)))
        a = self.close_gpu_lost(rig)
        sends = len(rig.tg.of("send"))
        rig.send(gpu_alert("GpuEccDoubleBit", "fp-gpu-ecc", at(1020), "anomaly"))
        self.run_for(rig, 60)
        self.assertEqual(rig.incident(a)["status"], "resolved", "A vẫn đóng")
        new = [i for i in rig.incidents() if i["id"] != a]
        self.assertEqual(len(new), 1, "lỗi ECC là sự cố mới B")
        eid = EpisodeOwnershipTests.episode_id(self, rig, "fp-gpu-ecc", at(1020))
        self.assertNotIn(eid, dict(rig.links(a)))
        self.assertEqual(len(rig.tg.of("send")) - sends, 1, "1 sendMessage mới cho B")

    def test_t14_same_signal_flapping_reopens_and_rings(self):
        rig = Rig(self, dag=gpu_topology(), clock=SimulatedClock(at(0)))
        a = self.close_gpu_lost(rig, with_overheat=True)
        rig.send(gpu_alert("GpuOverheat", "fp-gpu-heat", at(1020), "anomaly", "warning"))
        self.run_for(rig, 60)
        self.assertEqual([i["id"] for i in rig.incidents()], [a], "không tạo sự cố mới")
        self.assertEqual(rig.incident(a)["status"], "open", "mở lại A")
        rings = [c for c in self.replies(rig) if "mở lại" in c[2]]
        self.assertEqual(len(rings), 1, "1 tin reply reo chuông")
        self.assertIn(f"#{a}", rings[0][2])
        self.assertIn("GpuOverheat@gpu-0", rings[0][2])

    def test_t15_consequence_on_another_node_still_joins_closed_db_incident(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        # Same outage as RecoveryPhaseTests.db_outage, then the tail ends and the incident closes.
        helper = RecoveryPhaseTests("test_t6_db_outage_tail_stays_on_one_incident")
        helper.assertEqual, helper.assertIsNotNone, helper.assertIsNone = (
            self.assertEqual, self.assertIsNotNone, self.assertIsNone)
        inc_id = helper.db_outage(rig)
        rig.send(resolved(helper.fast_cat, at(600)), resolved(helper.fast_ord, at(600)),
                 resolved(helper.backup, at(600)))
        self.run_for(rig, 120)
        self.assertEqual(rig.incident(inc_id)["status"], "resolved")
        rig.send(slo("ServiceSloSlowBurn", "fp-ord-slow", at(735), "order-api"))
        self.run_for(rig, 60)
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "nhập vào sự cố DB như ENG-07")
        eid = EpisodeOwnershipTests.episode_id(self, rig, "fp-ord-slow", at(735))
        self.assertEqual(dict(rig.links(inc_id)).get(eid), "symptom")
        # L4: lab 11/12 #51, #56: a consequence on another node only edits the card.
        self.assertEqual([c for c in self.replies(rig) if "mở lại" in c[2]], [],
                         "mở lại vì hệ quả ở nút khác: chỉ sửa thẻ, không reo")

    def test_t16_new_signal_on_recovering_root_is_not_grouped(self):
        rig = Rig(self, dag=shop_backup_topology(), clock=SimulatedClock(at(0)))
        helper = RecoveryPhaseTests("test_t6_db_outage_tail_stays_on_one_incident")
        helper.assertEqual, helper.assertIsNotNone, helper.assertIsNone = (
            self.assertEqual, self.assertIsNotNone, self.assertIsNone)
        inc_id = helper.db_outage(rig)
        self.run_for(rig, 60)
        self.assertIsNotNone(rig.incident(inc_id).get("recovering_since"), "đang hồi phục")
        rig.send(alert("PostgresTooManyConnections", "fp-pg-conn", at(675), severity="warning",
                       host="workload-vm2", service="postgres", job="postgres", moni_state="anomaly"))
        self.run_for(rig, 60)
        eid = EpisodeOwnershipTests.episode_id(self, rig, "fp-pg-conn", at(675))
        self.assertNotIn(eid, dict(rig.links(inc_id)), "tín hiệu mới trên gốc không bị gom")
        new = [i for i in rig.incidents() if i["id"] != inc_id]
        self.assertEqual(len(new), 1, "sự cố mới")


def _example_inventory():
    """inventory.example.yml compiled the way bootstrap does (render_targets)."""
    import importlib.util
    root = pathlib.Path(__file__).resolve().parents[3]
    spec = importlib.util.spec_from_file_location("moni_render", root / "src/tools/render_targets.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    inv = mod.read_inventory(root / "deploy/inventories/inventory.example.yml")
    for i, host in enumerate(inv["hosts"]):
        if host.get("address") == "CHANGE_ME":
            host["address"] = f"100.64.0.{20 + i}"
    return inv, mod.build_targets_from_inventory(inv)


def _public_probe_down(labels, starts):
    keep = {k: v for k, v in labels.items() if k in ("host", "service", "path", "target_id")}
    return alert("ServiceHttpDown", "fp-" + labels["target_id"], starts, job="http",
                 severity="critical", moni_state="down", **keep)


class IngressTopologyTests(unittest.TestCase):
    """L10: Caddy is a DAG node; the public probes hang under it and their role."""

    def setUp(self):
        inv, targets = _example_inventory()
        self.dag = dagmod.load_topology(inv["topology"])
        self.public = [t["labels"] for t in targets["http.json"] if t["labels"].get("path") == "public"]

    def test_caddy_down_is_one_incident_rooted_at_cloud_ingress(self):
        rig = Rig(self, dag=self.dag)
        rig.send(*[_public_probe_down(lb, at(30)) for lb in self.public])
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["cloud-ingress"])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"],
                         ["public-catalog", "public-order", "public-payment"])

    def test_catalog_down_roots_at_catalog_api_and_impacts_public_catalog(self):
        rig = Rig(self, dag=self.dag)
        rig.send(alert("ExporterDown", "fp-exp-cat", at(30), host="cloud-workload", job="shop-api",
                       node="catalog-api", path="tailscale", moni_state="unknown"),
                 *[_public_probe_down(lb, at(30)) for lb in self.public
                   if lb["target_id"].startswith("http-cloud-catalog")])
        roots = [i["root_cause"] for i in rig.incidents()]
        self.assertEqual(roots, ["catalog-api"])
        self.assertIn("public-catalog", rig.incidents()[0]["blast_radius"]["impacted"])
