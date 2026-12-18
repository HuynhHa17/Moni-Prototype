"""PR 2b: the whole Engine pipeline with a SimulatedClock.

1. Ingest -> 2. Correlator & Blast Radius -> 3. Notifier,
the watermark beside it, HTTP 500 on database errors (CLN-02), the
Reconciler and Telegram rate limits (spec v12, section 3).
"""

import io
import json
import logging
import os
import pathlib
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
import app  # noqa: E402
from core import dag as dagmod  # noqa: E402
from core import correlator  # noqa: E402
from core.clock import SimulatedClock, format_time, parse_time  # noqa: E402
from delivery.notifier import (  # noqa: E402
    LogOnlyTelegram, Notifier, RateLimitedTelegram, TelegramError, TelegramRetryAfter, TokenBucket,
)
from storage import store  # noqa: E402
from storage.reconciler import Reconciler  # noqa: E402

# L59: VM1 runs the Engine on PostgreSQL 16, these tests on SQLite by default. With
# MONI_TEST_ENGINE_PG_DSN set (CI does), every Rig gets an empty PostgreSQL schema instead,
# so FOR UPDATE, jsonb, boolean and timestamp differences are exercised too.
PG_DSN = os.environ.get("MONI_TEST_ENGINE_PG_DSN")


def fresh_pg(dsn: str) -> str:
    """Empty the public schema of a *_test database and return its DSN."""
    import psycopg
    with psycopg.connect(dsn, autocommit=True) as conn:
        name = conn.execute("SELECT current_database()").fetchone()[0]
        if not name.endswith("_test"):
            raise RuntimeError(f"MONI_TEST_ENGINE_PG_DSN must name a *_test database, not {name!r}")
        conn.execute("DROP SCHEMA public CASCADE")
        conn.execute("CREATE SCHEMA public")
    store._INITIALIZED_TARGETS.discard(dsn)
    return dsn


T0 = "2026-12-10T09:00:00.000Z"
CHAT = "-100123"


def at(seconds: float) -> str:
    return format_time(parse_time(T0) + seconds)


def topology():
    return dagmod.load_topology({"nodes": [
        {"id": "feed-a", "kind": "power"},
        {"id": "rail-a", "kind": "power", "depends_on": ["feed-a"]},
        {"id": "srv-01", "kind": "host", "depends_on": ["rail-a"]},
    ]})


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
        self.db = db or (fresh_pg(PG_DSN) if PG_DSN else str(self.dir / "history.db"))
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
    def test_three_steps_run_in_order_and_watermark_comes_after_the_notifier(self):
        rig = Rig(self)
        order = []
        for name in ("_ingest", "_correlate", "_notify", "_watermark"):
            original = getattr(rig.engine, name)

            def spy(*args, _name=name, _original=original, **kwargs):
                order.append(_name)
                return _original(*args, **kwargs)
            setattr(rig.engine, name, spy)
        outcomes, code = rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        self.assertEqual((outcomes, code), (["new"], 200))
        self.assertEqual(order, ["_ingest", "_correlate", "_notify", "_watermark"])

    def test_first_card_goes_out_with_zero_buffer(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), severity="critical", host="srv-01"))
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1)
        self.assertEqual(sends[0][3], parse_time(at(30)))  # same simulated instant: 0 s
        self.assertIn("gốc: srv-01", sends[0][2])
        self.assertIn("[CRITICAL]", sends[0][2])
        incident = rig.incidents()[0]
        self.assertIsNone(incident["root_locked_at"])  # the watermark did not hold the card back
        self.assertEqual(rig.notification(incident["id"])[0], sends[0][1])


class IncidentLifecycleTests(unittest.TestCase):
    """Open, resolve and reopen of one incident root."""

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


class RetroactiveRootTests(unittest.TestCase):
    def test_late_root_moves_the_same_incident_and_edits_the_same_card(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        first = rig.incidents()[0]
        message_id = rig.tg.of("send")[0][1]

        rig.clock.advance(10)
        rig.send(alert("FeedOutputLost", "fp-feed", at(0), severity="critical", node="feed-a"))
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1, "no second incident, the first one is re-rooted")
        moved = incidents[0]
        self.assertEqual(moved["id"], first["id"])
        self.assertEqual(moved["root_cause"], "feed-a")
        self.assertEqual(moved["t0"], T0)
        self.assertEqual(moved["blast_radius"]["impacted"], ["rail-a", "srv-01"])
        roles = dict((role, ep) for ep, role in rig.links(moved["id"]))
        self.assertEqual(set(roles), {"root", "symptom"})

        self.assertEqual(len(rig.tg.of("send")), 1, "no new message while coalescing")
        rig.clock.advance(3)
        rig.engine.tick()
        edits = rig.tg.of("edit")
        self.assertEqual(len(edits), 1)
        self.assertEqual(edits[0][1], message_id)
        self.assertIn("gốc: feed-a", edits[0][2])
        replies = rig.tg.of("reply")
        self.assertEqual(len(replies), 1, "warning -> critical rings once with a reply")
        self.assertEqual(replies[0][4], message_id)

    def test_locked_root_is_never_moved(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        first = rig.incidents()[0]
        rig.clock.advance(200)  # past T_max = 2 x 90 s of the out-of-band branch
        rig.engine.tick()
        locked = rig.incident(first["id"])
        self.assertIsNotNone(locked["root_locked_at"])
        self.assertTrue(locked["stabilized_by_timeout"])

        rig.send(alert("FeedOutputLost", "fp-feed", at(0), node="feed-a"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["srv-01", "feed-a"])
        self.assertEqual([i["status"] for i in incidents], ["open", "open"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_relocation_is_refused_by_the_database_once_locked(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        incident = rig.incidents()[0]
        conn = store.connect(rig.db)
        try:
            store.update_incident(conn, incident["id"], root_locked_at=at(60))
            self.assertFalse(store.relocate_root(conn, incident["id"], "feed-a", T0))
        finally:
            conn.close()
        self.assertEqual(rig.incident(incident["id"])["root_cause"], "srv-01")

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


class DatabaseErrorTests(unittest.TestCase):
    """CLN-02: a failing batch answers 500 and sends nothing; Alertmanager resends it.
    While the Engine is down, Prometheus' EngineFailOpenRelay reaches on-call."""

    def test_db_down_answers_500_and_sends_no_telegram(self):
        rig = Rig(self)
        boom = alert("HostDown", "fp-srv", at(30), severity="critical", host="srv-01")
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
        self.assertIn("gốc: srv-01", sends[0][2])

    def test_watchdog_keeps_running_while_the_database_is_down(self):
        rig = Rig(self)
        watchdog = app.normalize_alert({"status": "firing", "fingerprint": "wd", "startsAt": at(0),
                                        "labels": {"alertname": "Watchdog"}}, 0)
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
            rig.clock.advance(60)
            outcomes, code = rig.send(watchdog)
        self.assertEqual((outcomes, code), (["watchdog"], 200))
        self.assertEqual(rig.metrics.last_processed, parse_time(at(90)))
        self.assertIn(f"engine_last_processed_timestamp_seconds {parse_time(at(90)):.3f}",
                      rig.metrics.render())

    def test_correlator_exception_answers_500_but_keeps_the_episode(self):
        rig = Rig(self)
        with mock.patch.object(rig.engine, "_correlate", side_effect=RuntimeError("bug")):
            outcomes, code = rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        self.assertEqual((outcomes, code), (["new"], 500))
        self.assertEqual(rig.tg.calls, [])
        self.assertEqual(rig.metrics.db_errors, 0, "a bug is not a database error")
        rig.clock.advance(5)
        rig.engine.tick()
        self.assertIn("gốc: srv-01", rig.tg.of("send")[0][2])

    def test_notifier_db_error_after_send_is_not_sent_twice(self):
        rig = Rig(self)
        boom = alert("HostDown", "fp-srv", at(30), host="srv-01")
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
        before.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="srv-01"))
        incident = before.incidents()[0]
        self.assertEqual(before.notification(incident["id"])[0], "local-1")

        # Restart with a bot token: the local card never reached Telegram.
        clock.advance(60)
        after = Rig(self, db=before.db, clock=clock)
        outcomes, code = after.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="srv-01"))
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
        outcomes, code = rig.send(alert("ServiceHttpDown", "fp-proxy", at(30), host="srv-01"))
        self.assertEqual((outcomes, code), (["new"], 200))
        self.assertEqual(rig.tg.calls, [])
        self.assertEqual(rig.metrics.telegram_errors, 1)
        self.assertIn('moni_engine_telegram_errors_total{reason="other"} 1', rig.metrics.render())

        rig.clock.advance(5)
        rig.engine.tick()
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 1)
        self.assertIn("gốc: srv-01", sends[0][2])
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
    """What seed_incidents.sql leaves in a database: a firing demo alert on rail-a
    and its open demo incident (dag_version seed-dsh12)."""
    conn = store.connect(rig.db)
    try:
        conn.execute(store._sql(conn, "INSERT INTO dag_snapshots (dag_version, dag_json, created_at) VALUES (?, ?j, ?)"),
                     (store.SEED_DAG_VERSION, '{"seed": "DSH-12"}', at(0)))
        store.record_alerts(conn, "seed", [alert("RailOutletDown", "seed-rail-a", at(0), severity="critical",
                                                 node="rail-a", moni_state="down")])
        incident = store.open_incident(conn, "rail-a", store.SEED_DAG_VERSION, at(0), severity="critical")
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
        rig.send(alert("RailOutletDown", "fp-real", at(30), severity="critical", node="rail-a", moni_state="down"))
        incidents = rig.incidents()
        real = [i for i in incidents if i["id"] != seed]
        self.assertEqual(len(real), 1)
        self.assertEqual(real[0]["root_cause"], "rail-a")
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

    def test_anomaly_left_by_a_recovered_root_also_waits_out_the_grace(self):
        rig = Rig(self, dag=vm2_topology())
        burn = alert("ErrorBurnFast", "fp-burn", at(30), severity="critical", host="workload-vm2",
                     service="inventory-api", job="inventory-api", moni_state="anomaly")
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)), http_down("moni-proxy", "fp-proxy", at(30)), burn)
        rig.clock.advance(120)
        rig.send(http_down("inventory-api", "fp-inventory-api", at(30)) | {"status": "resolved", "ends_at": at(150)})
        rig.clock.advance(4)  # moni-proxy clears at the next scrape; the 5m rate window lags behind
        rig.send(http_down("moni-proxy", "fp-proxy", at(30)) | {"status": "resolved", "ends_at": at(154)})
        self.assertEqual(len(rig.incidents()), 1, "no anomaly card inside the grace period")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assertEqual([(i["root_cause"], i["status"]) for i in rig.incidents()],
                         [("inventory-api", "resolved"), ("anomaly:inventory-api", "open")],
                         "still burning after the grace: it gets its own anomaly card")


def resolved(item, ends):
    return item | {"status": "resolved", "ends_at": ends}


def redundant_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "mains", "kind": "mains"},
        {"id": "feed-a", "kind": "power", "depends_on": ["mains"]},
        {"id": "feed-b", "kind": "power", "depends_on": ["mains"]},
        {"id": "rail-a", "kind": "power", "depends_on": ["feed-a"]},
        {"id": "rail-b", "kind": "power", "depends_on": ["feed-b"]},
        {"id": "srv-01-power", "kind": "power", "gate": "K_OF_N", "k": 1, "depends_on": ["rail-a", "rail-b"]},
        {"id": "sw-01", "kind": "switch", "gate": "K_OF_N", "k": 1, "depends_on": ["rail-a", "rail-b"]},
        {"id": "srv-01", "kind": "host", "gate": "ALL", "depends_on": ["srv-01-power", "sw-01"]},
        {"id": "rack-01-env", "kind": "sensor"},
    ]})


class SwitchAndPowerGroupTests(unittest.TestCase):
    """Redundant feeds: the host needs power (either feed) and the switch (one gate per node)."""

    def test_dead_switch_is_the_root_of_the_server_losing_network(self):
        rig = Rig(self, dag=redundant_topology())
        rig.send(alert("SwitchUnreachable", "fp-sw", at(0), host="sw-01", moni_state="unknown"))
        rig.clock.advance(60)
        rig.send(alert("ServerNetworkLinkDown", "fp-net", at(30), severity="critical", host="srv-01"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["sw-01"])
        radius = incidents[0]["blast_radius"]
        self.assertEqual(radius["impacted"], ["srv-01"])
        self.assertEqual(radius["unknown"], ["sw-01"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_one_feed_down_degrades_power_group_and_switch_but_not_the_host(self):
        rig = Rig(self, dag=redundant_topology())
        rig.send(alert("FeedOutputLost", "fp-feed-b", at(0), severity="critical", host="feed-b"),
                 alert("RailNoOutput", "fp-rail-b", at(1), severity="critical", host="rail-b"),
                 alert("ServerPsuRedundancyLost", "fp-psu", at(2), host="srv-01", moni_state="anomaly"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["feed-b"])
        radius = incidents[0]["blast_radius"]
        self.assertEqual(radius["impacted"], ["rail-b"])
        self.assertEqual(radius["degraded"], ["srv-01-power", "sw-01"])
        self.assertNotIn("srv-01", radius["impacted"] + radius["degraded"])
        self.assertIn("ServerPsuRedundancyLost", rig.tg.calls[-1][2])

    def test_rack_temperature_is_an_anomaly_card_of_its_own(self):
        rig = Rig(self, dag=redundant_topology())
        rig.send(alert("RackTempHigh", "fp-temp", at(0), host="rack-01-env", moni_state="anomaly"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["anomaly:rack-01-env"])


class SimulatedCardTests(unittest.TestCase):
    """CLN-06: simulated nodes are marked "(mô phỏng)" on the Telegram card."""

    def test_simulated_nodes_get_the_suffix_real_ones_do_not(self):
        dag = dagmod.load_topology({"nodes": [
            {"id": "feed-a", "kind": "power", "simulated": True},
            {"id": "rail-a", "kind": "power", "depends_on": ["feed-a"], "simulated": True},
            {"id": "workload-vm2", "kind": "vm"},
        ]})
        rig = Rig(self, dag=dag)
        rig.send(alert("FeedOutputLost", "fp-feed", at(0), severity="critical", host="feed-a", moni_state="down"),
                 alert("HostDown", "fp-vm2", at(0), severity="critical", host="workload-vm2", moni_state="down"))
        cards = {c[2].split("gốc: ", 1)[1].splitlines()[0]: c[2] for c in rig.tg.of("send")}
        self.assertEqual(sorted(cards), ["feed-a (mô phỏng)", "workload-vm2"])
        self.assertIn("IMPACTED: rail-a (mô phỏng)", cards["feed-a (mô phỏng)"])
        self.assertNotIn("mô phỏng", cards["workload-vm2"])

    def test_simulated_anomaly_card(self):
        dag = dagmod.load_topology({"nodes": [{"id": "rack-01-env", "kind": "sensor", "simulated": True}]})
        rig = Rig(self, dag=dag)
        rig.send(alert("RackTempHigh", "fp-temp", at(0), host="rack-01-env", moni_state="anomaly"))
        self.assertIn("tại: rack-01-env (mô phỏng)", rig.tg.of("send")[0][2])


class ReconcilerTests(unittest.TestCase):
    def test_restart_catches_up_and_closes_stale_after_wait(self):
        rig = Rig(self)
        # Before the crash: two alerts stored normally.
        rig.send(alert("Disk", "fp-old", at(0), host="web-1"))
        rig.send(alert("Disk", "fp-blind", at(0), host="web-2"))
        # Then the database died: the batch answered 500 and nothing was stored.
        with mock.patch.object(rig.engine, "connect", side_effect=db_down):
            _, code = rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
        self.assertEqual(code, 500)
        sent_before = len(rig.tg.of("send"))

        # Restart: new Engine, empty RAM, same database and Telegram chat.
        am = [{"fingerprint": "fp-srv", "startsAt": at(30),
               "labels": {"alertname": "HostDown", "host": "srv-01", "severity": "critical"},
               "annotations": {}, "status": {"state": "active"}},
              {"fingerprint": "fp-new", "startsAt": at(40), "labels": {"alertname": "Cpu", "host": "web-3",
                                                                       "severity": "warning"},
               "annotations": {}, "status": {"state": "active"}},
              {"fingerprint": "wd", "startsAt": at(0), "labels": {"alertname": "Watchdog"}}]

        def opener(url, timeout=None):
            return FakeResponse(json.dumps(am).encode())

        rig.clock.advance(120)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock)
        again.engine.reconciler = Reconciler(again.engine, app.normalize_alert,
                                             alertmanager_url="http://am:9093", opener=opener)
        report = again.engine.reconciler.startup()

        self.assertNotIn("wal", report)
        self.assertEqual(report["caught_up"], 2)
        # L16: episodes missing from Alertmanager wait out STALE_CLOSE_WAIT before closing.
        self.assertEqual(report["stale"], {"closed": 0, "pending": 2})
        by_root = {i["root_cause"]: i for i in again.incidents()}
        self.assertEqual(by_root["alert:fp-old"]["status"], "open")
        self.assertEqual(by_root["alert:fp-blind"]["status"], "open")
        self.assertEqual(by_root["srv-01"]["status"], "open")
        self.assertEqual(by_root["alert:fp-new"]["status"], "open")
        # The alert lost while the database was down came back through catch-up.
        self.assertEqual(len(rig.tg.of("send")), sent_before + 2)

        # Once STALE_CLOSE_WAIT elapses, both missing episodes are closed.
        again.clock.advance(660)
        again.engine.tick()
        by_root = {i["root_cause"]: i for i in again.incidents()}
        self.assertEqual(by_root["alert:fp-old"]["status"], "resolved")
        self.assertEqual(by_root["alert:fp-blind"]["status"], "resolved")
        self.assertEqual(by_root["srv-01"]["status"], "open")
        self.assertEqual(by_root["alert:fp-new"]["status"], "open")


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
        _, code = rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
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
        incident = store.open_incident(conn, "feed-a", version, T0)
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
            rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01"))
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
        rig.send(alert("ErrorBurnSlow", "fp-slo", at(0), host="workload-vm2", service="inventory-api",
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
                 alert("ErrorBurnFast", "fp-slo", at(5), severity="critical",
                       host="workload-vm2", service="inventory-api", moni_state="anomaly"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["workload-vm2"])
        roles = sorted(role for _, role in rig.links(incidents[0]["id"]))
        self.assertEqual(roles, ["root", "symptom"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertIn("ErrorBurnFast", rig.tg.of("send")[0][2])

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
        rig.send(alert("ErrorBurnFast", "fp-slo", at(10), severity="critical", host="workload-vm2",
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
        """An event received at t=80 with starts_at=t=30 must NOT advance
        W_prometheus to 80 - 30 = 50 and lock the incident it opened at t=30
        (the timeout, 2 x 30 s, is not reached by t=85)."""
        clock = SimulatedClock(at(80))
        rig = Rig(self, dag=topology(), clock=clock)
        rig.send(alert("HostDown", "fp-srv", at(30), host="srv-01", moni_state="down"))
        self.assertIsNone(rig.incidents()[0]["root_locked_at"])

        restarted = self._restart_rig(rig)
        restarted.clock.advance(5)
        restarted.engine.tick()
        self.assertIsNone(
            restarted.incidents()[0]["root_locked_at"],
            "W must come from event-time starts_at (t=30), never last_received_at (t=80)",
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

    def test_l17_blinded_node_does_not_raise_the_tunnel_card_to_critical(self):
        # L17, lab 12/12 vpn-cut #89: HostDown (critical) of the blinded EC2 raised the
        # warning VpnTunnelDown card to CRITICAL. An UNKNOWN node cannot set severity.
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(30), node="vpn-tunnel", moni_state="down"))
        rig.clock.advance(15)
        rig.send(alert("HostDown", "fp-cld-icmp", at(45), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        rig.clock.advance(4)
        rig.engine.tick()
        incidents = rig.incidents()
        self.assertEqual(len(incidents), 1)
        self.assertEqual(incidents[0]["severity"], "warning")
        texts = [call[2] for call in rig.tg.calls]
        self.assertFalse(any("CRITICAL" in t for t in texts), texts)

    def test_l17_unknown_root_alone_keeps_its_own_severity(self):
        # exporter-down: the root itself is UNKNOWN, its own severity still counts.
        rig = Rig(self, dag=self._cloud_dag())
        rig.send(alert("ExporterDown", "fp-exp", at(30), host="workload-vm2",
                       severity="critical", moni_state="unknown"))
        self.assertEqual(rig.incidents()[0]["severity"], "critical")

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
            _, code = rig.send(alert("HostDown", "fp-db", at(30), host="srv-01"))
        self.assertEqual(code, 500)
        self.assertIn("moni_engine_ready 0", rig.metrics.render())

        _, code = rig.send(alert("HostDown", "fp-db", at(30), host="srv-01"))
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
        rig.send(alert("HostDown", "fp-lock", at(30), severity="warning", host="srv-01"))
        rig.clock.advance(5)
        rig.send(alert("HostDown", "fp-lock-2", at(35), severity="critical", host="srv-01"))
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
        rig.send(alert("ErrorBurnFast", "fp-slo", at(30),
                       service="inventory-api", severity="critical", moni_state="anomaly"))
        self.assertEqual(rig.engine.notifier.sent, 1)


def three_service_topology():
    return dagmod.load_topology({"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres"]},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "svc-c", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "svc-a", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db"]},
        {"id": "svc-b", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db", "svc-a", "svc-c"]},
    ]})


class AnomalyParentChildChainTests(unittest.TestCase):
    """ENG-01: parent-child anomaly correlation within ANOMALY_CHAIN_WINDOW (180 s)."""

    def test_svc_a_slow_then_svc_b_slow_after_60s_folds_into_one_svc_a_card(self):
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("LatencyAnomaly", "fp-a-lat", at(0),
                       service="svc-a", severity="warning", moni_state="anomaly"))
        rig.clock.advance(60)
        rig.send(alert("LatencyAnomaly", "fp-b-lat", at(60),
                       service="svc-b", severity="warning", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:svc-a"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        rig.clock.advance(5)
        rig.engine.tick()
        latest_card = rig.tg.calls[-1][2]
        self.assertIn("LatencyAnomaly@svc-a", latest_card)
        self.assertIn("LatencyAnomaly@svc-b", latest_card)

    def test_svc_c_5xx_then_svc_b_slo_burn_folds_into_one_svc_c_card(self):
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("ErrorBurnFast", "fp-c-slo", at(0),
                       service="svc-c", severity="critical", moni_state="anomaly"))
        rig.clock.advance(45)
        rig.send(alert("ErrorBurnFast", "fp-b-slo", at(45),
                       service="svc-b", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:svc-c"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_svc_b_slow_before_svc_a_slow_does_not_reverse_merge(self):
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("LatencyAnomaly", "fp-b-first", at(0),
                       service="svc-b", severity="warning", moni_state="anomaly"))
        rig.clock.advance(60)
        rig.send(alert("LatencyAnomaly", "fp-a-later", at(60),
                       service="svc-a", severity="warning", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:svc-a", "anomaly:svc-b"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_svc_b_burn_15s_before_svc_c_burn_relocates_into_one_svc_c_card(self):
        # Both rules use `for: 2m`; svc-b may cross one evaluation (15 s)
        # earlier and already have its own card when svc-c lands.
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("ErrorBurnFast", "fp-b-early", at(0),
                       service="svc-b", severity="critical", moni_state="anomaly"))
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:svc-b"])
        rig.clock.advance(15)
        rig.send(alert("ErrorBurnFast", "fp-c-late", at(15),
                       service="svc-c", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:svc-c"])
        self.assertEqual(len(rig.tg.of("send")), 1, "the svc-b card is moved, not duplicated")
        rig.clock.advance(5)
        rig.engine.tick()
        latest_card = rig.tg.calls[-1][2]
        self.assertIn("ErrorBurnFast@svc-c", latest_card)
        self.assertIn("ErrorBurnFast@svc-b", latest_card)

    def test_svc_b_15s_earlier_in_same_batch_folds_into_one_svc_c_card(self):
        rig = Rig(self, dag=three_service_topology())
        rig.clock.advance(15)
        rig.send(alert("ErrorBurnFast", "fp-b-batch", at(0),
                       service="svc-b", severity="critical", moni_state="anomaly"),
                 alert("ErrorBurnFast", "fp-c-batch", at(15),
                       service="svc-c", severity="critical", moni_state="anomaly"))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:svc-c"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_child_earlier_than_skew_does_not_fold(self):
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("ErrorBurnFast", "fp-b-tooearly", at(0),
                       service="svc-b", severity="critical", moni_state="anomaly"))
        rig.clock.advance(45)
        rig.send(alert("ErrorBurnFast", "fp-c-toolate", at(45),
                       service="svc-c", severity="critical", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:svc-b", "anomaly:svc-c"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_two_anomalies_10_minutes_apart_open_two_separate_cards(self):
        rig = Rig(self, dag=three_service_topology())
        rig.send(alert("LatencyAnomaly", "fp-a-t0", at(0),
                       service="svc-a", severity="warning", moni_state="anomaly"))
        rig.clock.advance(600)
        rig.send(alert("LatencyAnomaly", "fp-b-t600", at(600),
                       service="svc-b", severity="warning", moni_state="anomaly"))

        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(open_roots, ["anomaly:svc-a", "anomaly:svc-b"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_parent_anomaly_resolving_first_splits_child_into_its_own_card_next_round(self):
        rig = Rig(self, dag=three_service_topology())
        first_a = alert("LatencyAnomaly", "fp-a-split", at(0),
                      service="svc-a", severity="warning", moni_state="anomaly")
        second_b = alert("LatencyAnomaly", "fp-b-split", at(60),
                      service="svc-b", severity="warning", moni_state="anomaly")
        rig.send(first_a)
        rig.clock.advance(60)
        rig.send(second_b)
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:svc-a"])

        # Parent svc-a anomaly resolves at t=240 while svc-b anomaly keeps firing
        rig.clock.advance(180)
        rig.send(resolved(first_a, at(240)))

        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["anomaly:svc-b"])
        self.assertEqual(len(rig.tg.of("send")), 2, "child splits out onto its own card without being lost")


class UnmappedServiceLabelTests(unittest.TestCase):
    """Lab 10/12, cards #5/#6: service="cloud-inventory-api" (not in the DAG) fell back to
    host=cloud-workload, so one stale service alert became "cloud-workload DOWN" with
    all 3 services IMPACTED."""

    def test_down_alert_with_service_not_in_dag_gets_topology_mismatch_card_not_host_down(self):
        rig = Rig(self, dag=three_service_topology())
        with self.assertLogs("webhook", level="WARNING") as logs:
            rig.send(alert("ServiceDown", "fp-stale", at(0), severity="critical",
                           host="cloud-workload", service="cloud-inventory-api", moni_state="down"))
        self.assertTrue(any("cloud-inventory-api" in line and "DAG" in line for line in logs.output))

        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["alert:fp-stale"])
        self.assertEqual(incidents[0]["blast_radius"], {}, "no fake blast radius")
        text = rig.tg.of("send")[0][2]
        self.assertIn("Không khớp topology", text)
        for sibling in ("cloud-workload", "svc-a", "svc-b", "svc-c"):
            self.assertNotIn(sibling, text)

        # An anomaly on the same unmapped service is placed at the service, not its host node.
        rig.send(alert("LatencyAnomaly", "fp-stale-lat", at(0), severity="warning",
                       host="cloud-workload", service="cloud-inventory-api", moni_state="anomaly"))
        roots = sorted(i["root_cause"] for i in rig.incidents())
        self.assertEqual(roots, ["alert:fp-stale", "anomaly:cloud-inventory-api"])

    def test_mapped_service_and_host_only_alerts_still_resolve_to_their_dag_nodes(self):
        rig = Rig(self, dag=three_service_topology())
        self.assertEqual(rig.engine.node_of({"service": "svc-a", "host": "cloud-workload"}), "svc-a")
        self.assertEqual(rig.engine.node_of({"service": "postgres", "host": "workload-vm2"}), "workload-db")
        self.assertEqual(rig.engine.node_of({"host": "cloud-workload"}), "cloud-workload")
        self.assertEqual(rig.engine.node_of({"node": "vpn-tunnel", "service": "nope"}), "vpn-tunnel")
        self.assertIsNone(rig.engine.node_of({"service": "cloud-inventory-api", "host": "cloud-workload"}))

        rig.send(alert("ServiceDown", "fp-a", at(0), severity="critical",
                       host="cloud-workload", service="svc-a", moni_state="down"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["svc-a"])
        self.assertNotIn("Không khớp topology", rig.tg.of("send")[0][2])


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()


def db_backed_topology():
    """three_service_topology plus the pg-backup job of VM2 (inventory.example.yml)."""
    return dagmod.load_topology({"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres"]},
        {"id": "pg-backup", "kind": "service", "depends_on": ["workload-vm2", "workload-db"]},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "svc-c", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "svc-a", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db"]},
        {"id": "svc-b", "kind": "service", "depends_on": ["cloud-workload", "vpn-tunnel", "workload-db", "svc-a", "svc-c"]},
    ]})


def burn(name, fingerprint, starts, service):
    return alert(name, fingerprint, starts, severity="critical", host="cloud-workload",
                 service=service, moni_state="anomaly")


def svc_http_down(service, fingerprint, starts):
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
            row = conn.execute(store._sql(conn, "SELECT id FROM episodes WHERE fingerprint = ? AND starts_at = ?"),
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
        """Fast+Slow burn at svc-a and svc-b (t=0); Fast resolves at t=600, Slow keeps firing."""
        fast_a = burn("ErrorBurnFast", "fp-a-fast", at(0), "svc-a")
        fast_b = burn("ErrorBurnFast", "fp-b-fast", at(0), "svc-b")
        rig.send(fast_a, burn("ErrorBurnSlow", "fp-a-slow", at(0), "svc-a"),
                 fast_b, burn("ErrorBurnSlow", "fp-b-slow", at(0), "svc-b"))
        step(rig, "SLO burn t=0")
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] == "open"],
                         ["anomaly:svc-a"])
        rig.clock.advance(570)
        rig.send(resolved(fast_a, at(600)), resolved(fast_b, at(600)))
        step(rig, "FastBurn resolved t=600")

    def test_t1_db_down_during_old_slo_burn_takes_only_new_episodes(self):
        rig = Rig(self, dag=three_service_topology())
        self.open_slo_cards(rig, self.assert_one_open_owner)
        old_card = next(i for i in rig.incidents() if i["status"] == "open")

        rig.clock.advance(960)  # t=1560: +26 min
        rig.send(svc_http_down("svc-b", "fp-b-http", at(1560)),
                 svc_http_down("svc-a", "fp-a-http", at(1560)),
                 pg_down(at(1560)), pg_container_down(at(1560)),
                 burn("ErrorBurnFast", "fp-a-fast", at(1565), "svc-a"),
                 burn("ErrorBurnFast", "fp-b-fast", at(1580), "svc-b"))
        self.assert_one_open_owner(rig, "DB down t=1560")
        rig.clock.advance(30)
        rig.engine.tick()
        self.assert_one_open_owner(rig, "tick t=1590")

        down = [i for i in rig.incidents() if i["status"] == "open" and i["root_cause"] == "workload-db"]
        self.assertEqual(len(down), 1, "1 sự cố gốc workload-db")
        db_links = dict(rig.links(down[0]["id"]))
        for fp, starts in (("fp-a-fast", at(1565)), ("fp-b-fast", at(1580))):
            eid = self.episode_id(rig, fp, starts)
            self.assertEqual(db_links.get(eid), "symptom", f"FastBurn mới {fp} là triệu chứng của DB")
            self.assertEqual(self.owners(rig, eid), ["workload-db"])
        for fp in ("fp-a-slow", "fp-b-slow"):
            eid = self.episode_id(rig, fp, at(0))
            self.assertEqual(self.owners(rig, eid), ["anomaly:svc-a"],
                             f"SlowBurn cũ {fp} ở lại thẻ anomaly cũ")
        self.assertEqual(rig.incident(old_card["id"])["status"], "open")
        self.assert_no_replacement_notice(rig)

    def test_t2_unlocked_rerooting_svc_b_svc_a_db_is_one_incident_without_notice(self):
        rig = Rig(self, dag=three_service_topology())
        self.open_slo_cards(rig, self.assert_one_open_owner)
        rig.clock.advance(960)
        rig.send(svc_http_down("svc-b", "fp-b-http", at(1560)))
        self.assert_one_open_owner(rig, "order HTTP down")
        rig.clock.advance(5)
        rig.send(svc_http_down("svc-a", "fp-a-http", at(1565)))
        self.assert_one_open_owner(rig, "svc-a HTTP down")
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
        rig = Rig(self, dag=three_service_topology())
        rig.send(svc_http_down("svc-b", "fp-b-http", at(0)))
        self.assert_one_open_owner(rig, "order")
        rig.clock.advance(5)
        rig.send(svc_http_down("svc-a", "fp-a-http", at(5)))
        self.assert_one_open_owner(rig, "svc-a")
        rig.clock.advance(5)
        rig.send(pg_down(at(10)))
        self.assert_one_open_owner(rig, "db")
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["workload-db"])
        self.assert_no_replacement_notice(rig)

    def test_t4_backup_stale_during_db_down_is_symptom_of_db_incident(self):
        rig = Rig(self, dag=db_backed_topology())
        rig.send(pg_down(at(0)))
        rig.clock.advance(360)
        rig.send(backup_stale(at(360)))
        self.assert_one_open_owner(rig, "BackupStale")
        open_incs = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in open_incs], ["workload-db"])
        eid = self.episode_id(rig, "fp-backup-stale", at(360))
        self.assertEqual(dict(rig.links(open_incs[0]["id"])).get(eid), "symptom")

    def test_t5_backup_stale_alone_opens_anomaly_card_at_pg_backup(self):
        rig = Rig(self, dag=db_backed_topology())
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
        """t=0 DB down; t=60 FastBurn svc-a/svc-b; t=360 BackupStale; t=600 root back."""
        self.pg = pg_down(at(0))
        self.ctr = pg_container_down(at(0))
        self.http_a = svc_http_down("svc-a", "fp-a-http", at(0))
        self.http_b = svc_http_down("svc-b", "fp-b-http", at(0))
        self.fast_a = burn("ErrorBurnFast", "fp-a-fast", at(60), "svc-a")
        self.fast_b = burn("ErrorBurnFast", "fp-b-fast", at(60), "svc-b")
        self.backup = backup_stale(at(360))
        rig.send(self.pg, self.ctr, self.http_a, self.http_b)
        self.run_for(rig, 60)
        rig.send(self.fast_a, self.fast_b)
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
                 resolved(self.http_a, at(600)), resolved(self.http_b, at(600)))
        return incs[0]["id"]

    def test_t6_db_outage_tail_stays_on_one_incident(self):
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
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
        rig.send(resolved(self.fast_a, at(720)))
        self.run_for(rig, 30)
        rig.send(resolved(self.backup, at(750)))
        self.run_for(rig, 150)  # t=900
        rig.send(resolved(self.fast_b, at(900)))
        self.run_for(rig, 60)   # t=960
        state()
        slow_a = burn("ErrorBurnSlow", "fp-a-slow", at(960), "svc-a")
        slow_b = burn("ErrorBurnSlow", "fp-b-slow", at(960), "svc-b")
        rig.send(slow_a, slow_b)
        self.run_for(rig, 60)
        state()

        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "không có sự cố id mới")
        links = dict(rig.links(inc_id))
        for fp in ("fp-a-slow", "fp-b-slow"):
            eid = EpisodeOwnershipTests.episode_id(self, rig, fp, at(960))
            self.assertEqual(links.get(eid), "symptom", f"{fp} là hệ quả của sự cố DB")
        rig.send(resolved(slow_a, at(1100)), resolved(slow_b, at(1100)))
        self.run_for(rig, 30)
        state()
        self.assertEqual(states[:2], ["open", "recovering"])
        self.assertEqual(states[-1], "resolved")
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id])
        self.assertEqual(len(rig.tg.of("send")), 1, "1 tin Telegram, chỉ sửa tại chỗ")
        self.assert_no_replacement_notice(rig)

    def test_t7_hold_expires_then_residual_never_opens_a_card(self):
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        rig.send(resolved(self.fast_a, at(600)), resolved(self.fast_b, at(600)),
                 resolved(self.backup, at(600)))
        slow_a = burn("ErrorBurnSlow", "fp-a-slow", at(615), "svc-a")
        rig.clock.advance(15)
        rig.send(slow_a)
        self.run_for(rig, 1200)  # t=1815 > 600 + 900
        inc = rig.incident(inc_id)
        self.assertEqual(inc["status"], "resolved", "đóng theo hết giờ giữ (b)")
        self.assertIsNotNone(inc.get("recovering_since"))
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "residual không mở thẻ mới")
        last = rig.tg.calls[-1][2]
        self.assertIn("Hệ quả còn đang tự hết", last)
        self.assertIn("ErrorBurnSlow@svc-a", last)

        rig.send(resolved(slow_a, at(1815)))
        self.run_for(rig, 30)
        rig.send(burn("ErrorBurnSlow", "fp-a-slow", at(1860), "svc-a"))
        self.run_for(rig, 30)
        new = [i for i in rig.incidents() if i["id"] != inc_id]
        self.assertEqual([i["root_cause"] for i in new], ["anomaly:svc-a"],
                         "SlowBurn mới (starts_at mới) ra thẻ bình thường")

    def test_t8_root_fails_again_while_recovering_returns_same_incident_to_red(self):
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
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
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        self.run_for(rig, 60)
        rig.send(burn("ErrorBurnFast", "fp-c-fast", at(660), "svc-c"))
        self.run_for(rig, 30)
        others = [i["root_cause"] for i in rig.incidents() if i["id"] != inc_id]
        self.assertEqual(others, ["anomaly:svc-c"])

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
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
        inc_id = self.db_outage(rig)
        self.run_for(rig, 60)
        since = rig.incident(inc_id).get("recovering_since")
        self.assertIsNotNone(since)
        again = Rig(self, db=rig.db, telegram=rig.tg, clock=rig.clock, dag=db_backed_topology())
        self.run_for(again, 30)
        self.assertEqual(again.incident(inc_id).get("recovering_since"), since)
        again.send(resolved(self.fast_a, at(720)), resolved(self.fast_b, at(720)))
        again.send(burn("ErrorBurnSlow", "fp-a-slow", at(735), "svc-a"))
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
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
        slow = alert("ErrorBurnSlow", "fp-a-slow", at(0), severity="warning",
                     host="cloud-workload", service="svc-a", moni_state="anomaly")
        rig.send(slow)
        RecoveryPhaseTests.run_for(self, rig, 120)
        card = rig.incidents()[0]
        self.assertEqual(card["root_cause"], "anomaly:svc-a")
        self.assertIsNotNone(rig.incident(card["id"])["root_locked_at"], "thẻ anomaly cũ đã khoá gốc")

        pg, h_a, h_b = (pg_down(at(120)), svc_http_down("svc-a", "fp-a-http", at(120)),
                            svc_http_down("svc-b", "fp-b-http", at(120)))
        rig.send(pg, h_a, h_b)
        RecoveryPhaseTests.run_for(self, rig, 60)
        rig.send(burn("ErrorBurnFast", "fp-a-fast", at(180), "svc-a"),
                 burn("ErrorBurnFast", "fp-b-fast", at(180), "svc-b"))
        fast_ids = [EpisodeOwnershipTests.episode_id(self, rig, fp, at(180))
                    for fp in ("fp-a-fast", "fp-b-fast")]
        self.check(rig, card["id"], fast_ids, "FastBurn mới")
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
            self.check(rig, card["id"], fast_ids, f"tick {rig.clock.now()}")
        db = next(i for i in rig.incidents() if i["root_cause"] == "workload-db")
        self.assertIsNotNone(db["root_locked_at"], "gốc DB đã khoá")

        rig.clock.advance(15)
        rig.send(resolved(pg, at(315)), resolved(h_a, at(315)), resolved(h_b, at(315)))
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
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
        # Same outage as RecoveryPhaseTests.db_outage, then the tail ends and the incident closes.
        helper = RecoveryPhaseTests("test_t6_db_outage_tail_stays_on_one_incident")
        helper.assertEqual, helper.assertIsNotNone, helper.assertIsNone = (
            self.assertEqual, self.assertIsNotNone, self.assertIsNone)
        inc_id = helper.db_outage(rig)
        rig.send(resolved(helper.fast_a, at(600)), resolved(helper.fast_b, at(600)),
                 resolved(helper.backup, at(600)))
        self.run_for(rig, 120)
        self.assertEqual(rig.incident(inc_id)["status"], "resolved")
        rig.send(burn("ErrorBurnSlow", "fp-b-slow", at(735), "svc-b"))
        self.run_for(rig, 60)
        self.assertEqual([i["id"] for i in rig.incidents()], [inc_id], "nhập vào sự cố DB như ENG-07")
        eid = EpisodeOwnershipTests.episode_id(self, rig, "fp-b-slow", at(735))
        self.assertEqual(dict(rig.links(inc_id)).get(eid), "symptom")
        # L4: lab 11/12 #51, #56: a consequence on another node only edits the card.
        self.assertEqual([c for c in self.replies(rig) if "mở lại" in c[2]], [],
                         "mở lại vì hệ quả ở nút khác: chỉ sửa thẻ, không reo")

    def test_t16_new_signal_on_recovering_root_is_not_grouped(self):
        rig = Rig(self, dag=db_backed_topology(), clock=SimulatedClock(at(0)))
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
    """L10: Caddy is a DAG node; its /healthz probe failing roots at cloud-ingress."""

    def setUp(self):
        inv, targets = _example_inventory()
        self.dag = dagmod.load_topology(inv["topology"])
        self.public = [t["labels"] for t in targets["http.json"] if t["labels"].get("path") == "public"]

    def test_caddy_down_is_one_incident_rooted_at_cloud_ingress(self):
        self.assertEqual([lb["service"] for lb in self.public], ["cloud-ingress"])
        rig = Rig(self, dag=self.dag)
        rig.send(*[_public_probe_down(lb, at(30)) for lb in self.public])
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["cloud-ingress"])
        self.assertEqual(incidents[0]["blast_radius"]["impacted"], [])


class LedgerFromEngineTests(unittest.TestCase):
    """L31 · E0: the Engine hands the card's root and lock state to the notifier."""

    def test_first_card_row_carries_the_incident_root_and_an_unlocked_root(self):
        rig = Rig(self)
        rig.send(alert("HostDown", "fp-srv", at(30), severity="critical", host="srv-01"))
        conn = store.connect(rig.db)
        try:
            row = conn.execute("SELECT kind, ring, root_cause, root_locked, severity FROM notification_log"
                               " WHERE action = 'send' ORDER BY id LIMIT 1").fetchone()
        finally:
            conn.close()
        self.assertEqual(tuple(row), ("card", 1, "srv-01", 0, "critical"))


def _lab_dag():
    return dagmod.load_topology({"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
        {"id": "cadvisor", "kind": "exporter", "depends_on": ["workload-vm2"]},
    ]})


def _series(metric, value, **labels):
    return {"metric": metric, "labels": labels, "min": float(value), "max": float(value)}


EC2_CUT = [
    _series("probe_success", 0, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    _series("up", 0, job="node", host="cloud-workload", path="tailscale"),
    _series("probe_success", 0, job="icmp", host="cloud-workload", path="tailscale"),
    _series("probe_success", 1, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
]
VM2_PING_BLOCKED = [
    _series("probe_success", 0, job="icmp", host="workload-vm2"),
    _series("up", 1, job="node", host="workload-vm2"),
    _series("up", 1, job="cadvisor", host="workload-vm2", service="cadvisor"),
    _series("up", 1, job="postgres", host="workload-vm2", service="postgres-exporter"),
]
VM2_ISOLATED = [dict(x, min=0.0, max=0.0) for x in VM2_PING_BLOCKED]


class FakeProbe:
    """Stands in for storage.prom_evidence: returns a fixed snapshot of raw series."""

    def __init__(self, series):
        self.series = series
        self.calls = 0

    def take(self, now):
        from core.evidence import Snapshot
        self.calls += 1
        return Snapshot(taken_at=now, series=self.series)


class EvidencePipelineTests(unittest.TestCase):
    """L32 · E1 wired into the Engine."""

    def rig(self, series):
        rig = Rig(self, dag=_lab_dag())
        rig.engine.evidence_probe = FakeProbe(series)
        return rig

    def test_vpn_cut_first_card_names_the_tunnel_before_vpntunneldown_fires(self):
        rig = self.rig(EC2_CUT)
        rig.send(alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        first = rig.tg.of("send")[0][2]
        self.assertIn("gốc: vpn-tunnel", first)
        self.assertIn("UNKNOWN: cloud-workload", first)
        self.assertIn("Bằng chứng", first)
        rig.clock.advance(15)
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(45), node="vpn-tunnel", moni_state="down"))
        incidents = rig.incidents()
        self.assertEqual([i["root_cause"] for i in incidents], ["vpn-tunnel"])  # never relocated
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_ping_blocked_does_not_hide_a_dead_database(self):
        rig = self.rig(VM2_PING_BLOCKED)
        rig.send(alert("HostDown", "fp-vm2", at(30), host="workload-vm2", severity="critical", moni_state="down"),
                 alert("WorkloadDatabaseDown", "fp-db", at(30), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        roots = sorted(i["root_cause"] for i in rig.incidents())
        self.assertEqual(roots, ["anomaly:workload-vm2", "workload-db"])
        db = next(i for i in rig.incidents() if i["root_cause"] == "workload-db")
        self.assertNotIn("workload-db", (db["blast_radius"] or {}).get("impacted", []))

    def test_vm2_cut_off_roots_at_the_host_even_when_an_exporter_alert_comes_first(self):
        rig = self.rig(VM2_ISOLATED)
        rig.send(alert("ExporterDown", "fp-cadv", at(30), host="workload-vm2", service="cadvisor", job="cadvisor",
                       severity="warning", moni_state="unknown"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["workload-vm2"])
        self.assertIn("gốc: workload-vm2", rig.tg.of("send")[0][2])

    def test_the_snapshot_is_stored_for_replay(self):
        rig = self.rig(EC2_CUT)
        rig.send(alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        conn = store.connect(rig.db)
        try:
            snap = store.latest_evidence_snapshot(conn, parse_time(at(30)))
        finally:
            conn.close()
        self.assertEqual(snap.series, EC2_CUT)

    def test_without_a_probe_or_snapshot_behaves_like_v1(self):
        rig = Rig(self, dag=_lab_dag())
        rig.send(alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        self.assertIn("gốc: cloud-workload", rig.tg.of("send")[0][2])

    def test_service_failures_never_trigger_a_probe(self):
        rig = self.rig(EC2_CUT)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(30), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        self.assertEqual(rig.engine.evidence_probe.calls, 0)


class EvidenceRecoveryTailTests(unittest.TestCase):
    """L32b, lab 14/12 09:27-09:31 (#189/#190). E1 put the first card on vpn-tunnel at once
    (no relocation), but two flaws showed:
    1. the card rang twice: HostDown (critical) of EC2, an UNKNOWN node, raised the
       channel's card to CRITICAL 4 s after it was sent, because the channel had no alert
       of its own yet (L17 counts UNKNOWN signals when nothing else is there);
    2. when the tunnel came back, VpnTunnelDown was still firing for ~50 s while the raw
       metrics already showed EC2 alive; E1 moved EC2's blind alerts out of #189 into a new
       "lost observation" card #190 (one more ring)."""

    def cut(self):
        rig = Rig(self, dag=_lab_dag())
        rig.engine.evidence_probe = FakeProbe(EC2_CUT)
        rig.send(alert("ExporterDown", "fp-exp", at(30), host="cloud-workload", path="tailscale", job="node",
                       severity="warning", moni_state="unknown"))
        rig.clock.advance(3)
        rig.send(alert("HostDown", "fp-cld", at(33), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        return rig

    def test_an_unknown_node_does_not_raise_the_channel_card_found_from_evidence(self):
        rig = self.cut()
        self.assertEqual(rig.tg.of("reply"), [])
        self.assertIn("[WARNING]", rig.tg.of("send")[0][2])

    def test_blind_alerts_of_an_open_incident_stay_there_when_the_host_is_seen_again(self):
        rig = self.cut()
        rig.clock.advance(4)
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(37), node="vpn-tunnel", moni_state="down"))
        rig.clock.advance(150)
        rig.engine.evidence_probe.series = [dict(x, min=1.0, max=1.0) for x in EC2_CUT]  # tunnel back
        rig.clock.advance(25)
        rig.engine.tick()
        rig.send(alert("HostDown", "fp-cld", at(33), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["vpn-tunnel"])
        self.assertEqual(len(rig.tg.of("send")), 1)


def _lab_dag_gpu():
    spec = {"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
        {"id": "cadvisor", "kind": "exporter", "depends_on": ["workload-vm2"]},
        {"id": "gpu-0", "kind": "gpu", "depends_on": ["workload-vm2"]},
    ]}
    return dagmod.load_topology(spec)


class IndependentRootsTests(unittest.TestCase):
    """L33 · E2: two failures on the same host that do not
    explain each other get one card each, the second sent the moment it arrives, and each
    one recovers on its own. Alertmanager's group_by [host] puts both in one group, so the
    second fault waits for group_interval (W1); the Engine must not."""

    def two_faults(self):
        rig = Rig(self, dag=_lab_dag_gpu())
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(30), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        rig.clock.advance(40)
        rig.send(alert("GpuLost", "fp-gpu", at(70), host="workload-vm2", service="gpu-0", gpu="0",
                       severity="critical", moni_state="down"))
        return rig

    def test_each_root_gets_its_own_card(self):
        rig = self.two_faults()
        self.assertEqual(sorted(i["root_cause"] for i in rig.incidents()), ["gpu-0", "workload-db"])
        sends = rig.tg.of("send")
        self.assertEqual(len(sends), 2)
        self.assertIn("gốc: workload-db", sends[0][2])
        self.assertIn("gốc: gpu-0", sends[1][2])

    def test_the_second_card_goes_out_when_the_second_fault_arrives(self):
        rig = self.two_faults()
        self.assertEqual(rig.tg.of("send")[1][3], parse_time(at(70)))

    def test_the_first_card_is_not_edited_or_rung_again_by_the_second_fault(self):
        rig = self.two_faults()
        first_msg = rig.tg.of("send")[0][1]
        self.assertEqual([e for e in rig.tg.of("edit") if e[1] == first_msg], [])
        self.assertEqual(rig.tg.of("reply"), [])

    def test_each_root_recovers_on_its_own(self):
        rig = self.two_faults()
        rig.clock.advance(30)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(30), status="resolved", ends=at(100),
                       host="workload-vm2", service="postgres-exporter", severity="critical", moni_state="down"))
        rig.clock.advance(1000)
        rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        state = {i["root_cause"]: i["status"] for i in rig.incidents()}
        self.assertEqual(state["workload-db"], "resolved")
        self.assertNotEqual(state["gpu-0"], "resolved")

    def test_a_host_failure_folds_the_unlocked_root_and_leaves_the_locked_one(self):
        """VM2 dies 20 s after the GPU and 60 s after the database. The database root is
        already locked (watermark past its t0): it stays its own card. The GPU root is not
        locked yet: it is the host's symptom and its card moves to the host."""
        rig = self.two_faults()
        rig.clock.advance(20)
        rig.send(alert("HostDown", "fp-vm2", at(90), host="workload-vm2", severity="critical", moni_state="down"))
        open_roots = sorted(i["root_cause"] for i in rig.incidents() if i["status"] != "resolved")
        self.assertEqual(open_roots, ["workload-db", "workload-vm2"])

    def test_a_host_failure_folds_every_unlocked_root_into_one_card(self):
        """Both roots still unlocked when VM2 dies: one host card, not a host card plus a
        leftover child card (relocation used to take only the first candidate)."""
        rig = Rig(self, dag=_lab_dag_gpu())
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(30), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        rig.clock.advance(5)
        rig.send(alert("GpuLost", "fp-gpu", at(35), host="workload-vm2", service="gpu-0", gpu="0",
                       severity="critical", moni_state="down"))
        rig.clock.advance(5)
        rig.send(alert("HostDown", "fp-vm2", at(40), host="workload-vm2", severity="critical", moni_state="down"))
        open_roots = [i["root_cause"] for i in rig.incidents() if i["status"] != "resolved"]
        self.assertEqual(open_roots, ["workload-vm2"])


class TimeOrderTests(unittest.TestCase):
    """L34 · E3 (W3): what an anomaly means depends on when it started relative to an
    outage on the same branch of the DAG. Alertmanager inhibit rules have no time order.
    * aftershock: starts after a root recovered, on that root's scope -> the old card;
    * precursor: on P, started before an outage rooted at P or below P -> a line
      "Dấu hiệu từ trước" on the outage card (no claim of cause), no extra ring;
    * trap: starts after the outage, on a node above it -> its own card."""

    def anomaly(self, name, fp, start, **labels):
        return alert(name, fp, start, severity="warning", moni_state="anomaly", **labels)

    def test_aftershock_after_vpn_recovery_joins_the_vpn_incident(self):
        """Lab 13/12 #156: HostNetworkDegraded on EC2 fired ~3 min after the tunnel came back."""
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(EC2_CUT)
        vpn = alert("VpnTunnelDown", "fp-vpn", at(0), node="vpn-tunnel", severity="critical", moni_state="down")
        host = alert("HostDown", "fp-cld", at(0), host="cloud-workload", path="tailscale",
                     severity="critical", moni_state="down")
        rig.send(vpn, host)
        for _ in range(12):  # the Engine ticks through the 3-minute cut, as on the lab
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.evidence_probe.series = [dict(x, min=1.0, max=1.0) for x in EC2_CUT]
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(0), status="resolved", ends=at(180), node="vpn-tunnel",
                       severity="critical", moni_state="down"),
                 alert("HostDown", "fp-cld", at(0), status="resolved", ends=at(180), host="cloud-workload",
                       path="tailscale", severity="critical", moni_state="down"))
        for _ in range(10):
            rig.clock.advance(15)
            rig.engine.tick()
        rig.send(self.anomaly("HostNetworkDegraded", "fp-net", at(330), host="cloud-workload", job="icmp",
                              path="tailscale"))
        rig.clock.advance(30)
        rig.engine.tick()
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["vpn-tunnel"])
        self.assertEqual(len(rig.tg.of("send")), 1)

    def test_precursor_on_the_same_node_is_shown_on_the_outage_card(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.send(self.anomaly("GpuOverheat", "fp-hot", at(0), host="workload-vm2", service="gpu-0", gpu="0"))
        rig.clock.advance(250)
        rig.send(alert("GpuLost", "fp-gpu", at(250), host="workload-vm2", service="gpu-0", gpu="0",
                       severity="critical", moni_state="down"))
        outage = [s for s in rig.tg.of("send") if "gốc: gpu-0" in s[2]]
        self.assertEqual(len(outage), 1)
        self.assertIn("Dấu hiệu từ trước: GpuOverheat@gpu-0", outage[0][2])
        self.assertNotIn("nguyên nhân", outage[0][2])

    def test_precursor_on_an_ancestor_is_shown_without_claiming_cause(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.send(self.anomaly("HostHighMemory", "fp-mem", at(0), host="workload-vm2", job="node"))
        rig.clock.advance(210)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(210), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        db = [s for s in rig.tg.of("send") if "gốc: workload-db" in s[2]]
        self.assertEqual(len(db), 1)
        self.assertIn("Dấu hiệu từ trước: HostHighMemory@workload-vm2", db[0][2])
        self.assertNotIn("nguyên nhân", db[0][2])
        self.assertEqual(rig.tg.of("reply"), [])

    def test_precursor_line_survives_later_edits(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.send(self.anomaly("HostHighMemory", "fp-mem", at(0), host="workload-vm2", job="node"))
        rig.clock.advance(210)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(210), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        rig.clock.advance(120)
        rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        db_msg = next(s[1] for s in rig.tg.of("send") if "gốc: workload-db" in s[2])
        edits = [e[2] for e in rig.tg.of("edit") if e[1] == db_msg]
        self.assertTrue(edits)
        self.assertIn("Dấu hiệu từ trước: HostHighMemory@workload-vm2", edits[-1])

    def test_trap_an_anomaly_that_starts_after_the_outage_is_not_a_precursor(self):
        """25% packet loss on VM2 and the database dies at the same moment; the loss alert
        (for: 2m) fires after the outage: two separate cards, no precursor line."""
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(0), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        rig.clock.advance(150)
        rig.send(self.anomaly("HostNetworkDegraded", "fp-net", at(150), host="workload-vm2", job="icmp"))
        self.assertEqual(sorted(i["root_cause"] for i in rig.incidents()),
                         ["anomaly:workload-vm2", "workload-db"])
        self.assertFalse([c for c in rig.tg.calls if len(c) > 2 and "Dấu hiệu từ trước" in str(c[2])])

    def test_an_anomaly_on_an_unrelated_branch_is_not_a_precursor(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.send(self.anomaly("GpuOverheat", "fp-hot", at(0), host="workload-vm2", service="gpu-0", gpu="0"))
        rig.clock.advance(200)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(200), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        db = next(s[2] for s in rig.tg.of("send") if "gốc: workload-db" in s[2])
        self.assertNotIn("Dấu hiệu từ trước", db)


EC2_CADDY_DOWN = [
    _series("probe_success", 1, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    _series("up", 1, job="node", host="cloud-workload", path="tailscale"),
    _series("probe_success", 1, job="icmp", host="cloud-workload", path="tailscale"),
    _series("probe_success", 0, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
]
VM2_FLAPPING = [dict(x, min=0.0, max=1.0) for x in VM2_PING_BLOCKED]


class MinimalRootSetTests(unittest.TestCase):
    """L35 · E4: the smallest set of roots that explains every
    'seen broken' signal and every node E1 lifted to DOWN, moved only while unlocked.
    Lab scenario: VM2 cut off from VM1 (vm2-net-cut.sh) while Caddy on EC2 is down."""

    def rig(self, series):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(series)
        return rig

    def exporter_down(self, service, job, start):
        return alert("ExporterDown", f"fp-{job}", start, host="workload-vm2", service=service, job=job,
                     severity="warning", moni_state="unknown")

    def caddy_down(self, start):
        return alert("ServiceHttpDown", "fp-caddy", start, host="cloud-workload", service="cloud-ingress",
                     path="public", severity="critical", moni_state="down")

    def open_roots(self, rig):
        return sorted(i["root_cause"] for i in rig.incidents() if i["status"] != "resolved")

    def test_vm2_cut_and_caddy_down_give_exactly_two_roots(self):
        rig = self.rig(VM2_ISOLATED + EC2_CADDY_DOWN)
        rig.send(self.exporter_down("cadvisor", "cadvisor", at(0)),
                 self.exporter_down("postgres-exporter", "postgres", at(0)),
                 self.caddy_down(at(0)))
        rig.clock.advance(15)
        rig.send(alert("HostDown", "fp-vm2", at(15), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        self.assertEqual(self.open_roots(rig), ["cloud-ingress", "workload-vm2"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_children_of_the_lifted_host_are_its_symptoms_not_roots(self):
        rig = self.rig(VM2_ISOLATED)
        rig.send(self.exporter_down("cadvisor", "cadvisor", at(0)),
                 self.exporter_down("postgres-exporter", "postgres", at(0)))
        self.assertEqual(self.open_roots(rig), ["workload-vm2"])
        card = rig.tg.of("send")[0][2]
        self.assertIn("gốc: workload-vm2", card)

    def test_undecided_evidence_first_then_dead_moves_the_unlocked_card_to_the_host(self):
        """The first ExporterDown arrives while the 30 s window still holds live samples;
        20 s later every path is dead. One card, moved to the host. L47: the host dead on
        every path is CRITICAL, so the warning card rings once more as it escalates (it
        used to stay a WARNING card for a dead host)."""
        rig = self.rig(VM2_FLAPPING)
        rig.send(self.exporter_down("cadvisor", "cadvisor", at(0)))
        rig.clock.advance(25)
        rig.engine.evidence_probe.series = VM2_ISOLATED
        rig.send(self.exporter_down("postgres-exporter", "postgres", at(25)))
        self.assertEqual(self.open_roots(rig), ["workload-vm2"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual([r[2] for r in rig.tg.of("reply")], ["‼️ Sự cố #1 tăng lên CRITICAL"])

    def test_a_locked_root_is_never_moved(self):
        """Same as above, but the first root was locked before the host went dark."""
        rig = self.rig(VM2_FLAPPING)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(0), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
        self.assertIsNotNone(rig.incidents()[0]["root_locked_at"])
        rig.engine.evidence_probe.series = VM2_ISOLATED
        rig.send(alert("HostDown", "fp-vm2", at(120), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        self.assertEqual(self.open_roots(rig), ["workload-db", "workload-vm2"])

    def test_a_lost_observation_card_becomes_the_host_card_when_the_host_really_dies(self):
        """Ping blocked first (E1: 'mất quan sát' card on VM2), then VM2 goes dark on every
        path: one card for VM2, not a lost-observation card plus an outage card."""
        rig = self.rig(VM2_PING_BLOCKED)
        rig.send(alert("HostDown", "fp-vm2", at(0), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        self.assertEqual(self.open_roots(rig), ["anomaly:workload-vm2"])
        rig.clock.advance(20)
        rig.engine.evidence_probe.series = VM2_ISOLATED
        rig.send(self.exporter_down("cadvisor", "cadvisor", at(20)),
                 self.exporter_down("postgres-exporter", "postgres", at(20)))
        rig.clock.advance(5)
        rig.engine.tick()
        self.assertEqual(self.open_roots(rig), ["workload-vm2"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        texts = [c[2] for c in rig.tg.calls]
        self.assertFalse([t for t in texts if "[RESOLVED]" in t], "VM2 chết thật thì không được báo đã ổn")
        replies = rig.tg.of("reply")
        self.assertEqual(len(replies), 1, "bất thường thành sự cố thật phải rung")
        self.assertIn("thành sự cố", replies[0][2])


class LostObservationStaysTests(unittest.TestCase):
    """Lab 14/12 10:23 (#193): ping to VM2 blocked (icmp-drop), every exporter alive. Round 1
    opened the 'mất quan sát' card; one second later the next round saw HostDown already
    linked to an open incident (that very card), skipped E1 as a recovery tail (L32b) and
    treated VM2 as down: the card turned into a CRITICAL outage of workload-vm2."""

    def test_ping_blocked_stays_a_lost_observation_across_rounds(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(VM2_PING_BLOCKED)
        host = alert("HostDown", "fp-vm2", at(0), host="workload-vm2", job="icmp",
                     severity="critical", moni_state="down")
        rig.send(host)
        rig.clock.advance(1)
        rig.send(host)  # Alertmanager re-sends; the timer ticks too
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["anomaly:workload-vm2"])
        self.assertFalse([c for c in rig.tg.calls if "[CRITICAL]" in str(c[2])])
        self.assertEqual(rig.tg.of("reply"), [])

    def test_a_lost_observation_does_not_reopen_a_recent_host_outage(self):
        """Lab 14/12 10:3x: #193 (wrongly CRITICAL) was in its recovery hold when ping was
        blocked again. HostDown is the same signal on the same root, so ENG-10 took it as a
        flap and reopened #193 in red, although E1 had just seen VM2 alive."""
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(VM2_ISOLATED)   # a real VM2 outage first
        host = alert("HostDown", "fp-vm2", at(0), host="workload-vm2", job="icmp",
                     severity="critical", moni_state="down")
        rig.send(host)
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.evidence_probe.series = [dict(x, min=1.0, max=1.0) for x in VM2_ISOLATED]
        rig.send(alert("HostDown", "fp-vm2", at(0), status="resolved", ends=at(120), host="workload-vm2",
                       job="icmp", severity="critical", moni_state="down"))
        for _ in range(20):
            rig.clock.advance(15)
            rig.engine.tick()
        self.assertEqual(rig.incidents()[0]["status"], "resolved")
        rig.engine.evidence_probe.series = VM2_PING_BLOCKED                  # 5 min later: ping only
        rig.send(alert("HostDown", "fp-vm2", at(420), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        for _ in range(8):   # many rounds: the 10:33:21 step ("lỗi lại trong lúc hồi phục") too
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        state = {i["root_cause"]: i["status"] for i in rig.incidents()}
        self.assertEqual(state.get("workload-vm2"), "resolved", "không mở lại sự cố VM2 chết")
        self.assertEqual(state.get("anomaly:workload-vm2"), "open")
        self.assertFalse([c for c in rig.tg.of("reply") if "mở lại" in c[2]])
        vm2_msg = rig.tg.of("send")[0][1]
        self.assertFalse([e for e in rig.tg.of("edit") if e[1] == vm2_msg and "[CRITICAL]" in e[2]
                          and e[3] > parse_time(at(420))])


EC2_CUT_CADDY_DOWN = [dict(x, min=0.0, max=0.0) if x["labels"].get("path") == "public" else x for x in EC2_CUT]


class SeenDownUnderAnUnknownParentTests(unittest.TestCase):
    """Lab 14/12 17:51–18:37 (w2_vpn_and_caddy, 3/3): Caddy died, 10 s later the tunnel was
    cut. cloud-workload became UNKNOWN, so cloud-ingress (seen down over the public path,
    which does not ride the tunnel) was no longer a root: its card moved into the VPN
    incident and Caddy only came back as its own card ~270 s later, after the tunnel. An
    UNKNOWN parent explains nothing; a node seen down under it stays a root."""

    def test_the_rule_lives_in_the_engine_not_in_the_correlator(self):
        """The correlator alone cannot tell 'blind because the channel died' from 'UNKNOWN by
        its own signal' (a switch that stopped answering, which must keep absorbing the
        server that lost its link: SwitchAndPowerGroupTests). The Engine knows the channel."""
        dag = _lab_dag_gpu()
        obs = {"vpn-tunnel": correlator.DOWN, "cloud-workload": correlator.UNKNOWN,
               "cloud-ingress": correlator.DOWN}
        self.assertNotIn("cloud-ingress", correlator.find_roots(dag, obs))

    def test_a_child_of_a_confirmed_down_parent_is_still_its_symptom(self):
        dag = _lab_dag_gpu()
        obs = {"workload-vm2": correlator.DOWN, "workload-db": correlator.DOWN}
        self.assertEqual(correlator.find_roots(dag, obs), ["workload-vm2"])

    def test_caddy_down_then_vpn_cut_keeps_two_cards(self):
        rig = Rig(self, dag=_lab_dag_gpu(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(EC2_CUT_CADDY_DOWN)
        caddy = alert("ServiceHttpDown", "fp-caddy", at(0), host="cloud-workload", service="cloud-ingress",
                      path="public", severity="critical", moni_state="down")
        rig.send(caddy)
        rig.clock.advance(15)
        rig.send(alert("HostDown", "fp-cld", at(15), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"),
                 alert("VpnTunnelDown", "fp-vpn", at(15), node="vpn-tunnel", severity="warning", moni_state="down"))
        for _ in range(6):
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        self.assertEqual(sorted(i["root_cause"] for i in rig.incidents() if i["status"] != "resolved"),
                         ["cloud-ingress", "vpn-tunnel"])
        caddy_msg = rig.tg.of("send")[0][1]
        self.assertFalse([e for e in rig.tg.of("edit") if e[1] == caddy_msg and "gốc: vpn-tunnel" in e[2]])
        self.assertEqual(len(rig.tg.of("send")), 2)


def _lab_dag_with_exporter():
    spec = {"nodes": [
        {"id": "vpn-tunnel", "kind": "tunnel"},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"]},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "node-exporter", "kind": "exporter", "depends_on": ["workload-vm2"]},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
        {"id": "cadvisor", "kind": "exporter", "depends_on": ["workload-vm2"]},
        {"id": "gpu-0", "kind": "gpu", "depends_on": ["workload-vm2"]},
    ]}
    return dagmod.load_topology(spec)


class SignalWithoutOwnSeriesTests(unittest.TestCase):
    """Lab 14/12 08:57:57 (e4_vm2_cut_and_caddy #2): VM2 cut off, the first alert was
    ExporterDown{job=node}, which the rule labels node="node-exporter". up{job="node"}
    carries only host=workload-vm2, so node-exporter had no series of its own: E1 said
    'undecided', the first card was node-exporter UNKNOWN, and 4 s later it became the
    VM2 outage with one more ring. The snapshot already showed every path to VM2 dead."""

    def test_an_undecided_node_under_a_host_dead_on_every_path_lifts_to_the_host(self):
        rig = Rig(self, dag=_lab_dag_with_exporter(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(VM2_ISOLATED)
        rig.send(alert("ExporterDown", "fp-node", at(0), host="workload-vm2", node="node-exporter", job="node",
                       severity="warning", moni_state="unknown"))
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["workload-vm2"])
        self.assertIn("gốc: workload-vm2", rig.tg.of("send")[0][2])
        rig.clock.advance(3)
        rig.send(alert("HostDown", "fp-vm2", at(3), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual(rig.tg.of("reply"), [])

    def test_an_exporter_down_on_a_live_host_stays_the_exporters_own_card(self):
        """Only the exporter process died: VM2 still answers ping and its other jobs."""
        rig = Rig(self, dag=_lab_dag_with_exporter(), clock=SimulatedClock(at(0)))
        alive_but_node = [dict(x, min=0.0, max=0.0) if x["labels"].get("job") == "node" else x
                          for x in VM2_PING_BLOCKED if x["labels"].get("job") != "icmp"]
        alive_but_node.append(_series("probe_success", 1, job="icmp", host="workload-vm2"))
        rig.engine.evidence_probe = FakeProbe(alive_but_node)
        rig.send(alert("ExporterDown", "fp-node", at(0), host="workload-vm2", node="node-exporter", job="node",
                       severity="warning", moni_state="unknown"))
        self.assertNotIn("workload-vm2", [i["root_cause"] for i in rig.incidents()])


class LockedLostObservationTests(unittest.TestCase):
    """Lab 15/12 17:58 and 18:13 (e4_ping_then_cut): ping to VM2 blocked, the lost-observation
    card locked within a minute; 30 s after HostDown VM2 was really cut off. L35 only moved an
    UNLOCKED card, so the outage opened a second card next to one that still said 'VM2 alive'.
    The root lock is about which node is the root; here the node stays the same (VM2), only
    the lost observation turns into an outage: the same card must take it, locked or not."""

    def test_a_locked_lost_observation_card_still_becomes_the_outage(self):
        rig = Rig(self, dag=_lab_dag_with_exporter(), clock=SimulatedClock(at(0)))
        rig.engine.evidence_probe = FakeProbe(VM2_PING_BLOCKED)
        rig.send(alert("HostDown", "fp-vm2", at(0), host="workload-vm2", job="icmp",
                       severity="critical", moni_state="down"))
        for _ in range(8):
            rig.clock.advance(15)
            rig.engine.tick()
        self.assertIsNotNone(rig.incidents()[0]["root_locked_at"])
        rig.engine.evidence_probe.series = VM2_ISOLATED
        rig.send(alert("ExporterDown", "fp-node", at(120), host="workload-vm2", node="node-exporter", job="node",
                       severity="warning", moni_state="unknown"))
        for _ in range(4):
            rig.clock.advance(15)
            rig.engine.tick()
        rig.engine.notifier.flush(rig.engine.connect, force=True)
        self.assertEqual([i["root_cause"] for i in rig.incidents() if i["status"] != "resolved"], ["workload-vm2"])
        self.assertEqual(len(rig.tg.of("send")), 1)
        self.assertEqual(len([r for r in rig.tg.of("reply") if "thành sự cố" in r[2]]), 1)
        self.assertFalse([c for c in rig.tg.calls if "[RESOLVED]" in str(c[2])])


class AnomalyFlapTests(unittest.TestCase):
    """L60, baseline 17/12 14:31-15:23: HostNetworkDegraded on cloud-workload came and went
    for 50 minutes and opened 4 anomaly cards (#359-362), 4 rings for one flapping path.
    The same signal coming back on the same node within 30 minutes reopens the old card:
    an edit, no new card, no ring. A new signal, or a return after 30 minutes, is new."""

    run_for = RecoveryPhaseTests.run_for

    def degraded(self, fingerprint, starts, name="HostNetworkDegraded", severity="warning"):
        return alert(name, fingerprint, starts, severity=severity, host="srv-01", moni_state="anomaly")

    def flap_once(self, rig, start, stop, fingerprint="fp-net"):
        rig.clock.advance(start - (rig.clock.now() - parse_time(at(0))))
        item = self.degraded(fingerprint, at(start))
        rig.send(item)
        self.run_for(rig, 30)
        rig.clock.advance(stop - (rig.clock.now() - parse_time(at(0))))
        rig.send(resolved(item, at(stop)))
        self.run_for(rig, 60)
        return item

    def test_same_signal_back_within_30_minutes_edits_the_old_card_without_ringing(self):
        rig = Rig(self, clock=SimulatedClock(at(0)))
        self.flap_once(rig, 0, 120)
        first = rig.incidents()
        self.assertEqual([(i["root_cause"], i["status"]) for i in first], [("anomaly:srv-01", "resolved")])
        sends, replies = len(rig.tg.of("send")), len(rig.tg.of("reply"))
        for start in (300, 900, 1500):
            self.flap_once(rig, start, start + 120)
        self.assertEqual([i["id"] for i in rig.incidents()], [first[0]["id"]], "không mở thẻ mới")
        self.assertEqual(len(rig.tg.of("send")) - sends, 0, "không sendMessage mới")
        self.assertEqual(len(rig.tg.of("reply")) - replies, 0, "không reo chuông")
        edits = [c[2] for c in rig.tg.of("edit")]
        self.assertTrue(any("Chập chờn: mở lại 3 lần" in t for t in edits), edits[-3:])

    def test_return_after_30_minutes_is_a_new_card(self):
        rig = Rig(self, clock=SimulatedClock(at(0)))
        self.flap_once(rig, 0, 120)
        self.flap_once(rig, 120 + 1900, 120 + 2000)
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["anomaly:srv-01", "anomaly:srv-01"])
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_a_different_signal_on_the_same_node_is_a_new_card(self):
        rig = Rig(self, clock=SimulatedClock(at(0)))
        self.flap_once(rig, 0, 120)
        rig.clock.advance(180)
        rig.send(self.degraded("fp-cpu", at(300), name="HostHighCpu"))
        self.run_for(rig, 30)
        self.assertEqual(len(rig.incidents()), 2)
        self.assertEqual(len(rig.tg.of("send")), 2)

    def test_reopened_card_that_turns_critical_still_rings(self):
        rig = Rig(self, clock=SimulatedClock(at(0)))
        self.flap_once(rig, 0, 120)
        replies = len(rig.tg.of("reply"))
        rig.clock.advance(180)
        rig.send(self.degraded("fp-net", at(300), severity="critical"))
        self.run_for(rig, 30)
        self.assertEqual(len(rig.incidents()), 1)
        self.assertEqual(len(rig.tg.of("reply")) - replies, 1, "lên CRITICAL vẫn reo")


class ShortTunnelBlipTests(unittest.TestCase):
    """L61, baseline 17/12 02:22 (#357/#358). The tunnel to EC2 dropped for ~25 s: #357
    (root vpn-tunnel) closed at once when the raw metrics showed EC2 back, but EC2's
    HostDown/ExporterDown kept firing for another minute (keep_firing_for). E1 found EC2
    alive and moved them into a new "lost observation" card #358, sent as CRITICAL
    (HostDown's severity) and ringing, for a host it had just seen alive."""

    run_for = RecoveryPhaseTests.run_for

    def blip(self):
        rig = Rig(self, dag=_lab_dag(), clock=SimulatedClock(at(30)))
        rig.engine.evidence_probe = FakeProbe(EC2_CUT)
        self.exp = alert("ExporterDown", "fp-exp", at(30), host="cloud-workload", path="tailscale", job="node",
                         severity="warning", moni_state="unknown")
        self.down = alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                          severity="critical", moni_state="down")
        rig.send(self.exp, self.down)
        self.assertIn("gốc: vpn-tunnel", rig.tg.of("send")[0][2])
        rig.engine.evidence_probe.series = [dict(x, min=1.0, max=1.0) for x in EC2_CUT]  # tunnel back
        return rig

    def test_tail_of_a_closed_tunnel_incident_opens_no_new_card(self):
        rig = self.blip()
        self.run_for(rig, 90)
        rig.send(resolved(self.exp, at(120)), resolved(self.down, at(120)))
        self.run_for(rig, 30)
        self.assertEqual([i["root_cause"] for i in rig.incidents()], ["vpn-tunnel"])
        self.assertEqual(len(rig.tg.of("send")), 1, "không mở thẻ mất quan sát cho đuôi cảnh báo")
        self.assertEqual(rig.tg.of("reply"), [])

    def test_a_lost_observation_card_of_a_host_seen_alive_is_never_critical(self):
        rig = self.blip()
        self.run_for(rig, 960)  # past the recovery hold: still blind, host alive
        cards = [c for c in rig.tg.of("send") if "Bất thường" in c[2]]
        self.assertEqual(len(cards), 1, "quá thời gian giữ mà vẫn mất quan sát thì có thẻ")
        lost = next(i for i in rig.incidents() if i["root_cause"] == "anomaly:cloud-workload")
        self.assertEqual(lost["severity"], "warning")
        self.assertFalse([r for r in rig.tg.of("reply") if "CRITICAL" in r[2]])


def _lab_dag_uplink():
    return dagmod.load_topology({"nodes": [
        {"id": "vm1-uplink", "kind": "uplink"},
        {"id": "vpn-tunnel", "kind": "tunnel", "observed_via": ["vm1-uplink"]},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
        {"id": "cloud-ingress", "kind": "service", "depends_on": ["cloud-workload"],
         "observed_via": ["vm1-uplink"], "aliases": ["caddy"]},
        {"id": "workload-vm2", "kind": "vm"},
        {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres-exporter"]},
    ]})


UPLINK_LOST = [
    _series("probe_success", 0, job="uplink", host="monitoring-vm1", node="vm1-uplink", instance="1.1.1.1"),
    _series("probe_success", 0, job="uplink", host="monitoring-vm1", node="vm1-uplink", instance="8.8.8.8"),
    _series("probe_success", 0, job="vpn-tunnel", host="cloud-workload", node="vpn-tunnel", path="tailscale"),
    _series("up", 0, job="node", host="cloud-workload", path="tailscale"),
    _series("probe_success", 0, job="icmp", host="cloud-workload", path="tailscale"),
    _series("probe_success", 0, job="http", host="cloud-workload", service="cloud-ingress", path="public"),
    _series("up", 1, job="node", host="workload-vm2"),
]


class Vm1UplinkTests(unittest.TestCase):
    """L62, lab 16/12 14:04: VM1 lost its Internet link for ~8 minutes. The Engine opened
    6 incidents rooted at vpn-tunnel, cloud-ingress and cloud-workload: the DAG had no node
    for VM1's own way out, so everything seen through it looked broken. With vm1-uplink
    (probed from VM1 to two public resolvers) as the observation channel of the tunnel and
    of the public HTTPS path, one card names VM1's uplink and the rest is UNKNOWN."""

    def rig(self):
        rig = Rig(self, dag=_lab_dag_uplink())
        rig.engine.evidence_probe = FakeProbe(UPLINK_LOST)
        return rig

    def lose_uplink(self, rig):
        rig.send(alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        rig.clock.advance(5)
        rig.send(alert("ServiceHttpDown", "fp-caddy", at(35), host="cloud-workload", service="cloud-ingress",
                       path="public", severity="critical", moni_state="down"))
        rig.clock.advance(5)
        rig.send(alert("VpnTunnelDown", "fp-vpn", at(40), node="vpn-tunnel", moni_state="down"))
        rig.clock.advance(5)
        rig.send(alert("MonitoringUplinkDown", "fp-up", at(45), node="vm1-uplink", host="monitoring-vm1",
                       severity="critical", moni_state="down"))
        for _ in range(4):
            rig.clock.advance(15)
            rig.engine.tick()

    def test_one_incident_rooted_at_the_uplink(self):
        rig = self.rig()
        self.lose_uplink(rig)
        live = [i for i in rig.incidents() if i["status"] == "open"]
        self.assertEqual([i["root_cause"] for i in live], ["vm1-uplink"])
        unknown = set((live[0]["blast_radius"] or {}).get("unknown", []))
        self.assertTrue({"vpn-tunnel", "cloud-workload", "cloud-ingress"} <= unknown, unknown)

    def test_first_card_already_names_the_uplink_from_raw_metrics(self):
        rig = self.rig()
        rig.send(alert("HostDown", "fp-cld", at(30), host="cloud-workload", path="tailscale",
                       severity="critical", moni_state="down"))
        self.assertIn("gốc: vm1-uplink", rig.tg.of("send")[0][2])

    def test_a_dead_vm2_is_still_its_own_root_while_the_uplink_is_down(self):
        rig = self.rig()
        self.lose_uplink(rig)
        rig.send(alert("WorkloadDatabaseDown", "fp-db", at(120), host="workload-vm2", service="postgres-exporter",
                       severity="critical", moni_state="down"))
        live = sorted(i["root_cause"] for i in rig.incidents() if i["status"] == "open")
        self.assertEqual(live, ["vm1-uplink", "workload-db"])
