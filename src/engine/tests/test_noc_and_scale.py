"""End-to-end system tests for NOC operational lifecycle (NOC-01) and 500-host topology hot-reload (SCALE-01)."""

from __future__ import annotations

import importlib.util
import json
import pathlib
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
ENGINE_DIR = REPO_ROOT / "src/engine"
if str(ENGINE_DIR) not in sys.path:
    sys.path.insert(0, str(ENGINE_DIR))

from app import Handler, ThreadingHTTPServer  # noqa: E402
from core.clock import SimulatedClock, format_time  # noqa: E402
from core.dag import load_topology  # noqa: E402
from delivery.metrics import Metrics  # noqa: E402
from delivery.notifier import Notifier, RateLimitedTelegram, card_reply_markup, noc_stage_of  # noqa: E402
from engine import Engine  # noqa: E402


def _load_tool(name: str, rel: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


class MarkupSpyTelegram:
    """Spy simulating a real Telegram Bot API client supporting Inline Keyboards & callbacks."""

    real = True
    supports_markup = True

    def __init__(self):
        self.sent: list[dict] = []
        self.edits: list[dict] = []
        self.callbacks: list[dict] = []
        self.updates_queue: list[dict] = []
        self._next_id = 100

    def send(self, chat_id: str, text: str, reply_to: str | None = None, reply_markup: dict | None = None) -> str:
        self._next_id += 1
        mid = str(self._next_id)
        self.sent.append({"chat_id": chat_id, "message_id": mid, "text": text, "reply_to": reply_to, "reply_markup": reply_markup})
        return mid

    def edit(self, chat_id: str, message_id: str, text: str, reply_markup: dict | None = None) -> None:
        self.edits.append({"chat_id": chat_id, "message_id": message_id, "text": text, "reply_markup": reply_markup})

    def get_updates(self, offset: int | None = None, timeout: int = 2) -> list[dict]:
        out = [u for u in self.updates_queue if offset is None or u.get("update_id", 0) >= offset]
        return out

    def answer_callback(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> None:
        self.callbacks.append({"id": callback_query_id, "text": text, "show_alert": show_alert})


class NocLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimulatedClock(1_765_500_000.0)
        self.dag = load_topology({
            "nodes": [
                {"id": "workload-vm2", "kind": "vm"},
                {"id": "workload-db", "kind": "service", "depends_on": ["workload-vm2"], "aliases": ["postgres"]},
            ]
        })
        self.spy = MarkupSpyTelegram()
        self.metrics = Metrics()

    def _firing_db_alert(self, status: str = "firing", starts_at: float | None = None, ends_at: float | None = None) -> dict:
        t_st = format_time(self.clock.now() if starts_at is None else starts_at)
        t_end = format_time(ends_at) if ends_at is not None else ""
        return {
            "fingerprint": "fp-db-noc-01",
            "status": status,
            "starts_at": t_st,
            "ends_at": t_end,
            "alertname": "WorkloadDatabaseDown",
            "host": "workload-vm2",
            "service": "postgres",
            "severity": "critical",
            "labels": {
                "alertname": "WorkloadDatabaseDown",
                "host": "workload-vm2",
                "service": "postgres",
                "severity": "critical",
                "moni_state": "down",
            },
            "annotations": {"summary": "PostgreSQL ngừng phản hồi"},
        }

    def test_2am_unacked_auto_recovery_keeps_ticket_open_until_explicit_operator_close(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(pathlib.Path(tmp) / "noc.db")
            notifier = Notifier(RateLimitedTelegram(self.spy, self.clock), "-100999888", self.clock)
            eng = Engine(db_path, clock=self.clock, dag=self.dag, notifier=notifier, metrics=self.metrics)

            t0 = self.clock.now()
            _, code = eng.process("g1", [self._firing_db_alert("firing", starts_at=t0)])
            self.assertEqual(code, 200)
            self.assertEqual(len(self.spy.sent), 1)
            # Initial card has [👁 Nhận xử lý (ACK)] button, NOT close yet
            kb0 = self.spy.sent[0]["reply_markup"]["inline_keyboard"][0]
            self.assertEqual([b["callback_data"] for b in kb0], ["ack:1"])
            self.assertEqual(self.metrics.incidents_unacked, 1)
            self.assertEqual(self.metrics.incidents_awaiting_close, 1)

            # Guard: cannot CLOSE while telemetry is still actively DOWN (HTTP 409)
            ok_premature, code_premature, msg_premature, _ = eng.apply_operator_action(1, "close", "@ca_truc")
            self.assertFalse(ok_premature)
            self.assertEqual(code_premature, 409)
            self.assertIn("chưa thể Đóng ca", msg_premature)

            # 2:02 AM: DB restarts itself before anyone ACKs -> status='resolved', but NOC stage is UNACKED_RECOVERED!
            self.clock.advance(120.0)
            _, code2 = eng.process("g1", [self._firing_db_alert("resolved", starts_at=t0, ends_at=self.clock.now())])
            self.assertEqual(code2, 200)
            self.clock.advance(5.0)
            eng.notifier.flush(eng.connect, force=True)

            conn = eng.connect()
            try:
                stage_row = conn.execute("SELECT status, noc_stage FROM incidents_labeled WHERE id = 1").fetchone()
            finally:
                conn.close()
            self.assertEqual(stage_row, ("resolved", "UNACKED_RECOVERED"))
            self.assertEqual(self.metrics.incidents_unacked, 1)
            self.assertEqual(self.metrics.incidents_awaiting_close, 1)
            self.assertIn("UNACKED_RECOVERED", self.spy.edits[-1]["text"])
            # Recovered unacked card exposes BOTH ACK and CLOSE buttons
            kb_rec = self.spy.edits[-1]["reply_markup"]["inline_keyboard"][0]
            self.assertEqual([b["callback_data"] for b in kb_rec], ["ack:1", "close:1"])

            # Unauthorized chat callback is strictly rejected
            self.spy.updates_queue = [
                {
                    "update_id": 500,
                    "callback_query": {
                        "id": "cb-evil",
                        "from": {"username": "intruder"},
                        "message": {"chat": {"id": -100111222}},
                        "data": "ack:1",
                    },
                },
                {
                    "update_id": 501,
                    "callback_query": {
                        "id": "cb-ack",
                        "from": {"username": "noc_shift_a"},
                        "message": {"chat": {"id": -100999888}},
                        "data": "ack:1",
                    },
                },
            ]
            handled = eng.poll_telegram_once()
            self.assertEqual(handled, 1)
            self.assertEqual(self.metrics.incidents_unacked, 0)
            self.assertEqual(self.metrics.incidents_awaiting_close, 1)

            conn = eng.connect()
            try:
                row_inv = conn.execute("SELECT noc_stage, acked_by FROM incidents_labeled WHERE id = 1").fetchone()
            finally:
                conn.close()
            self.assertEqual(row_inv, ("INVESTIGATING", "@noc_shift_a"))
            self.assertIn("[INVESTIGATING] @noc_shift_a", self.spy.edits[-1]["text"])

            # Operator closes with RCA note via /close command
            self.spy.updates_queue.append({
                "update_id": 502,
                "message": {
                    "message_id": 777,
                    "from": {"username": "noc_shift_a"},
                    "chat": {"id": -100999888},
                    "text": "/close #1 OOM killer restart postgres, đã tăng work_mem limit",
                },
            })
            self.assertEqual(eng.poll_telegram_once(), 1)
            self.assertEqual(self.metrics.incidents_awaiting_close, 0)

            conn = eng.connect()
            try:
                row_closed = conn.execute("SELECT noc_stage, op_closed_by, op_note FROM incidents_labeled WHERE id = 1").fetchone()
            finally:
                conn.close()
            self.assertEqual(row_closed, ("CLOSED", "@noc_shift_a", "OOM killer restart postgres, đã tăng work_mem limit"))
            self.assertIn("[CLOSED]", self.spy.edits[-1]["text"])
            self.assertIn("OOM killer restart postgres", self.spy.edits[-1]["text"])
            self.assertEqual(self.spy.edits[-1]["reply_markup"], {"inline_keyboard": []})

    def test_http_incidents_action_endpoint_validates_and_updates_db(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = str(pathlib.Path(tmp) / "http_noc.db")
            eng = Engine(db_path, clock=self.clock, dag=self.dag)
            eng.process("g1", [self._firing_db_alert("firing")])

            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.db_path = db_path
            server.metrics = self.metrics
            server.engine = eng
            port = server.server_address[1]
            th = threading.Thread(target=server.serve_forever, daemon=True)
            th.start()
            try:
                def post_action(payload: dict):
                    req = urllib.request.Request(
                        f"http://127.0.0.1:{port}/incidents/action",
                        data=json.dumps(payload).encode("utf-8"),
                        method="POST",
                        headers={"Content-Type": "application/json"},
                    )
                    try:
                        with urllib.request.urlopen(req, timeout=3) as resp:
                            return resp.status, json.loads(resp.read().decode("utf-8"))
                    except urllib.error.HTTPError as err:
                        return err.code, json.loads(err.read().decode("utf-8"))

                code_ack, body_ack = post_action({"incident_id": 1, "action": "ack", "actor": "ha.noc"})
                self.assertEqual(code_ack, 200)
                self.assertEqual(body_ack["incident"]["noc_stage"], "ACKNOWLEDGED")

                code_guard, body_guard = post_action({"incident_id": 1, "action": "close", "actor": "ha.noc"})
                self.assertEqual(code_guard, 409)
                self.assertFalse(body_guard["ok"])
            finally:
                server.shutdown()
                server.server_close()


class DynamicInventoryAndHotReloadTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.rt = _load_tool("moni_rt_scale", "src/tools/render_targets.py")
        cls.disc = _load_tool("moni_disc_scale", "src/tools/discover_inventory.py")

    def test_cmdb_and_docker_discovery_compile_and_engine_hot_reloads_dag_without_restart(self):
        base_inv = self.rt.read_inventory(REPO_ROOT / "deploy/inventories/inventory.example.yml")
        for h in base_inv["hosts"]:
            if h["address"] == "CHANGE_ME":
                h["address"] = "192.0.2.21"

        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = pathlib.Path(tmp)
            dag_file = tmp_dir / "dag.json"
            out_dir = tmp_dir / "targets"

            # Initial render (9 nodes)
            dag0 = self.rt.build_dag_from_inventory(base_inv)
            dag_file.write_text(json.dumps(dag0), encoding="utf-8")

            clock = SimulatedClock(1_765_600_000.0)
            from core.dag import load_json
            eng = Engine(str(tmp_dir / "scale.db"), clock=clock, dag=load_json(dag0), dag_path=str(dag_file))
            # Before discovery, new service billing-api is unmapped
            self.assertIsNone(eng.node_of({"alertname": "ServiceHttpDown", "service": "billing-api", "host": "srv-billing-01"}))

            # Discover a new host + service from CMDB JSON and a new container from Docker labels
            cmdb_file = tmp_dir / "cmdb.json"
            cmdb_file.write_text(json.dumps({
                "results": [
                    {
                        "name": "srv-billing-01",
                        "primary_ip4": {"address": "198.51.100.45/24"},
                        "site": {"slug": "onprem-lab"},
                        "rack": {"name": "rack-02"},
                        "custom_fields": {"team": "payments", "profiles": ["node", "cadvisor", "icmp"]},
                    }
                ],
                "services": [
                    {"id": "billing-db", "host": "srv-billing-01", "aliases": ["pg-billing"]},
                ],
            }), encoding="utf-8")

            docker_file = tmp_dir / "docker.json"
            docker_file.write_text(json.dumps([
                {
                    "Labels": {
                        "com.docker.compose.project": "payments",
                        "com.docker.compose.service": "billing-api",
                        "moni.node_id": "billing-api",
                        "moni.depends_on": "billing-db",
                    }
                }
            ]), encoding="utf-8")

            base_json = tmp_dir / "base.json"
            base_json.write_text(json.dumps(base_inv), encoding="utf-8")

            rc = self.disc.main([
                "--merge-base", str(base_json),
                "--cmdb-json", str(cmdb_file),
                "--docker-inspect-json", str(docker_file),
                "--docker-host", "srv-billing-01",
                "--output-dir", str(out_dir),
                "--dag-output", str(dag_file),
            ])
            self.assertEqual(rc, 0)
            self.assertTrue((out_dir / "node.json").is_file())

            # Engine refresh() hot-reloads the new dag.json atomically with ZERO restart!
            old_ver = eng.dag.version
            eng.refresh()
            self.assertNotEqual(eng.dag.version, old_ver)
            self.assertEqual(eng.node_of({"alertname": "ServiceHttpDown", "service": "billing-api", "host": "srv-billing-01"}), "billing-api")

            # Verify cascading failure on newly discovered host collapses into 1 incident card!
            t0 = format_time(clock.now())
            eng.process("g-bill", [
                {
                    "fingerprint": "fp-host-bill",
                    "status": "firing",
                    "starts_at": t0,
                    "ends_at": "",
                    "alertname": "HostDown",
                    "host": "srv-billing-01",
                    "service": "",
                    "severity": "critical",
                    "labels": {"alertname": "HostDown", "host": "srv-billing-01", "severity": "critical", "moni_state": "down"},
                    "annotations": {},
                },
                {
                    "fingerprint": "fp-svc-bill",
                    "status": "firing",
                    "starts_at": t0,
                    "ends_at": "",
                    "alertname": "ServiceHttpDown",
                    "host": "srv-billing-01",
                    "service": "billing-api",
                    "severity": "critical",
                    "labels": {"alertname": "ServiceHttpDown", "host": "srv-billing-01", "service": "billing-api", "severity": "critical", "moni_state": "down"},
                    "annotations": {},
                },
            ])
            conn = eng.connect()
            try:
                open_rows = conn.execute("SELECT root_cause, blast_radius_json FROM incidents WHERE status = 'open'").fetchall()
            finally:
                conn.close()
            self.assertEqual(len(open_rows), 1)
            self.assertEqual(open_rows[0][0], "srv-billing-01")
            radius = json.loads(open_rows[0][1])
            self.assertIn("billing-api", radius["impacted"])
            self.assertIn("billing-db", radius["impacted"])

    def test_500_host_enterprise_scale_compiles_and_correlates_under_1500ms(self):
        rep = self.disc.benchmark_scale(500)
        self.assertEqual(rep["hosts"], 500)
        self.assertGreaterEqual(rep["dag_nodes"], 1500)
        self.assertEqual(rep["prometheus_node_targets"], 500)
        self.assertEqual(rep["roots_identified"], ["rack-tor-01", "vpn-cloud-ap"])
        self.assertEqual(rep["cards_emitted"], 2)
        self.assertGreaterEqual(rep["raw_abnormal_nodes_collapsed"], 150)
        self.assertLess(rep["correlate_blast_radius_ms"], 1500.0)


if __name__ == "__main__":
    unittest.main()
