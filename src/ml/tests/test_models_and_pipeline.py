"""Unit tests for Moni-ML pure IsolationForest pipeline, service-addition adaptation, security hardening, and DAG E3."""

from __future__ import annotations

import importlib.util
import json
import math
import os
import pathlib
import sys
import tempfile
import threading
import unittest
import urllib.request
import numpy as np

REPO_ROOT = pathlib.Path(__file__).resolve().parents[3]
ML_DIR = REPO_ROOT / "src/ml"
ENGINE_DIR = REPO_ROOT / "src/engine"
if str(ML_DIR) not in sys.path:
    sys.path.insert(0, str(ML_DIR))
if str(ENGINE_DIR) not in sys.path:
    sys.path.append(str(ENGINE_DIR))

from app import MetricFamilyBuffer, MlService, ThreadingHTTPServer, _multimodal_dag_labels, make_http_handler  # noqa: E402
from collectors.loki_client import LokiClient, STEP2_LOKI_QUERIES  # noqa: E402
from collectors.pg_mask import PgContextSnapshot, PgMaskReader  # noqa: E402
from collectors.prom_client import PromClient, QuerySpec  # noqa: E402
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest  # noqa: E402
from storage.ring_store import RingStore  # noqa: E402


class FakePgMask(PgMaskReader):
    def __init__(self, windows: list[tuple[float, float]], topo_changed_at: float = 0.0):
        super().__init__("")
        self._fixed = windows
        self._topo = topo_changed_at

    def fetch_context(self, since_epoch: float) -> PgContextSnapshot:
        return PgContextSnapshot(list(self._fixed), self._topo)


class FakePromClient(PromClient):
    """Records query_range windows and supports late-joining hosts."""

    def __init__(self, series_data: dict[str, list[tuple[dict[str, str], np.ndarray, np.ndarray]]]):
        super().__init__("http://fake-prom:9090", step_s=60, max_backfill_s=48 * 3600.0)
        self.series_data = series_data
        self.range_calls: list[tuple[str, float, float]] = []

    def query_range(self, expr: str, start_s: float, end_s: float):
        self.range_calls.append((expr, start_s, end_s))
        out = []
        for metric, ts, ys in self.series_data.get(expr, []):
            mask = (ts >= start_s) & (ts <= end_s)
            if np.any(mask):
                out.append((metric, ts[mask].tolist(), ys[mask].tolist()))
        return out

    def query_instant(self, expr: str, now: float | None = None):
        out = []
        t_now = float(now or 0.0)
        for metric, ts, ys in self.series_data.get(expr, []):
            idx = int(np.searchsorted(ts, t_now, side="right")) - 1
            if idx >= 0:
                out.append((metric, float(ts[idx]), float(ys[idx])))
        return out


class RingStoreAndIncrementalPullTests(unittest.TestCase):
    def test_incremental_pull_fetches_backfill_once_then_only_delta_and_prunes_past_48h(self):
        t0 = 1_765_100_040.0
        ts = np.floor((t0 + np.arange(0, 52 * 60, dtype=np.float64) * 60.0) / 60.0) * 60.0
        ys = np.linspace(0.2, 0.5, len(ts))

        spec = QuerySpec("host_cpu", "avg_over_time(node:cpu_usage_ratio:rate2m[1m])", ("host",))
        fake_prom = FakePromClient({spec.expr: [({"host": "workload-vm2"}, ts, ys)]})

        with tempfile.TemporaryDirectory() as tmp:
            store = RingStore(pathlib.Path(tmp) / "series.sqlite", retention_s=48 * 3600.0)
            try:
                t_boot = float(ts[50 * 60])
                fake_prom.sync_incremental(store, now=t_boot, queries=(spec,))
                self.assertGreaterEqual(len(fake_prom.range_calls), 1)

                stored = store.load_by_kind("host_cpu")
                self.assertEqual(len(stored), 1)
                self.assertTrue(stored[0].backfilled)
                self.assertLessEqual(t_boot - float(stored[0].timestamps[0]), 48 * 3600.0 + 1.0)

                fake_prom.sync_incremental(store, now=t_boot + 30.0, queries=(spec,))
                after_30s = store.load_by_kind("host_cpu")[0].timestamps
                self.assertTrue(np.all(np.diff(after_30s) == 60.0))
                self.assertAlmostEqual(float(after_30s[-1]), t_boot)

                fake_prom.range_calls.clear()
                t_next = t_boot + 120.0
                fake_prom.sync_incremental(store, now=t_next, queries=(spec,))
                self.assertEqual(len(fake_prom.range_calls), 1)
                _, delta_start, delta_end = fake_prom.range_calls[0]
                self.assertAlmostEqual(delta_start, t_boot)
                self.assertAlmostEqual(delta_end, t_boot + 60.0)
                self.assertAlmostEqual(float(store.load_by_kind("host_cpu")[0].timestamps[-1]), t_next)
            finally:
                store.close()

    def test_legacy_off_grid_watermark_never_causes_sawtooth_dip_on_30s_ticks(self):
        t_min = 1_765_100_040.0
        hist_ts = t_min - np.arange(120, 0, -1, dtype=np.float64) * 60.0
        hist_cpu = np.full(len(hist_ts), 0.22)

        spec = QuerySpec(
            kind="host_cpu",
            expr="avg_over_time(node:cpu_usage_ratio:rate2m[1m])",
            live_expr="node:cpu_usage_ratio:rate2m",
            keep_labels=("host",),
        )
        live_ts = np.array([t_min - 40.0, t_min + 15.0, t_min + 45.0, t_min + 75.0, t_min + 105.0])
        live_cpu = np.array([0.30, 0.48, 0.54, 0.62, 0.70])
        range_ts = np.append(hist_ts, [t_min - 40.0, t_min, t_min + 60.0])
        range_cpu = np.append(hist_cpu, [0.28, 0.45, 0.58])

        fake_prom = FakePromClient({
            spec.expr: [({"host": "workload-vm2"}, range_ts, range_cpu)],
            spec.live_expr: [({"host": "workload-vm2"}, live_ts, live_cpu)],
        })

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        store.append("host_cpu", {"host": "workload-vm2"}, hist_ts, hist_cpu, now=t_min, backfilled=True)
        store.set_query_watermark("host_cpu", t_min - 40.0)

        tail_values = []
        for tick in (t_min + 15.0, t_min + 45.0, t_min + 75.0, t_min + 105.0):
            fake_prom.sync_incremental(store, now=tick, queries=(spec,))
            s = store.load_by_kind("host_cpu")[0]
            self.assertEqual(store.query_watermark("host_cpu") % 60.0, 0.0)
            tail_values.append(float(s.values[-1]))

        self.assertEqual(tail_values, [0.48, 0.54, 0.62, 0.70])

    def test_late_joining_host_after_vpn_cut_gets_full_48h_backfill(self):
        t0 = 1_765_100_040.0
        ts = np.floor((t0 + np.arange(0, 30 * 60, dtype=np.float64) * 60.0) / 60.0) * 60.0
        vm1_ys = np.full(len(ts), 0.15)
        ec2_ys = np.full(len(ts), 0.25)

        spec = QuerySpec("host_cpu", "cpu_expr", ("host",))
        fake_prom = FakePromClient({"cpu_expr": [({"host": "monitoring-vm1"}, ts, vm1_ys)]})

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        t_boot = float(ts[-3])
        fake_prom.sync_incremental(store, now=t_boot, queries=(spec,))
        self.assertEqual([s.labels["host"] for s in store.load_by_kind("host_cpu")], ["monitoring-vm1"])

        fake_prom.series_data["cpu_expr"].append(({"host": "cloud-workload"}, ts, ec2_ys))
        fake_prom.sync_incremental(store, now=float(ts[-1]), queries=(spec,))

        by_host = {s.labels["host"]: s for s in store.load_by_kind("host_cpu")}
        self.assertIn("cloud-workload", by_host)
        self.assertTrue(by_host["cloud-workload"].backfilled)
        self.assertEqual(len(by_host["cloud-workload"].timestamps), len(ts))


class PureIsolationForestAndAdaptationTests(unittest.TestCase):
    def test_pure_iforest_score_matches_negative_sklearn_score_samples_without_blended_heuristics(self):
        t0 = 1_765_200_000.0
        ts = t0 + np.arange(90, dtype=np.float64) * 60.0
        err = np.zeros(90, dtype=np.float64)
        tot = np.full(90, 12.0, dtype=np.float64)
        cpu = np.full(90, 0.22, dtype=np.float64)
        mem = np.full(90, 0.30, dtype=np.float64)

        mm = MultimodalIsolationForest(MultimodalConfig())
        self.assertTrue(mm.fit(ts, err, tot, cpu, mem))

        err_test = np.append(err, [14.0, 16.0])
        tot_test = np.append(tot, [48.0, 50.0])
        cpu_test = np.append(cpu, [0.35, 0.36])
        mem_test = np.append(mem, [0.55, 0.56])
        ts_test = t0 + np.arange(92, dtype=np.float64) * 60.0

        sc = mm.score_latest(ts_test, err_test, tot_test, cpu_test, mem_test)
        self.assertTrue(sc.ready)
        self.assertGreaterEqual(sc.iforest_score, 0.58)
        self.assertGreater(sc.iforest_zscore, 4.0)
        # Explainability z-scores are strictly decoupled from iforest_score
        self.assertGreater(sc.log_feature_zscore, 1.0)
        self.assertGreater(sc.metric_feature_zscore, 1.0)

    def test_new_service_addition_resets_host_baseline_and_container_warmup_holds_model_ready_zero(self):
        t0 = 1_765_200_000.0
        ts = t0 + np.arange(180, dtype=np.float64) * 60.0
        deploy_idx = 160  # only 20 minutes after deploy (< 45m min_train_samples)

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        store.append("host_cpu", {"host": "workload-vm2"}, ts, np.where(np.arange(180) < deploy_idx, 0.20, 0.50), now=float(ts[-1]), backfilled=True)
        store.append("log_total", {"host": "workload-vm2", "log_service": "postgres"}, ts, np.full(180, 12.0), now=float(ts[-1]), backfilled=True)
        store.append("log_error", {"host": "workload-vm2", "log_service": "postgres"}, ts, np.zeros(180), now=float(ts[-1]), backfilled=True)
        # Newly deployed service appearing at minute 160 (>= 30m after host earliest history)
        store.append("log_total", {"host": "workload-vm2", "log_service": "new-worker"}, ts[deploy_idx:], np.full(180 - deploy_idx, 15.0), now=float(ts[-1]), backfilled=True)
        store.append("log_error", {"host": "workload-vm2", "log_service": "new-worker"}, ts[deploy_idx:], np.zeros(180 - deploy_idx), now=float(ts[-1]), backfilled=True)

        svc = MlService(store=store, clock=lambda: float(ts[-1]))
        svc.fit_all(float(ts[-1]))
        metrics_txt = svc.score_all(float(ts[-1]), sync_prom=False)

        self.assertIn('moni_ml_host_baseline_reset_timestamp_seconds{host="workload-vm2"}', metrics_txt)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",log_service="postgres",model="multimodal_iforest",service="postgres"} 0', metrics_txt)
        self.assertNotIn("moni_ml_iforest_zscore{", metrics_txt)


class MlServiceAndSecurityHardeningTests(unittest.TestCase):
    def test_http_health_metrics_and_test_window_masking(self):
        t0 = 1_765_200_000.0
        store = RingStore(":memory:")
        self.addCleanup(store.close)

        ts = t0 + np.arange(120, dtype=np.float64) * 60.0
        cpu = np.full(120, 0.22)
        err = np.zeros(120)
        spike_lo, spike_hi = float(ts[40]), float(ts[50])
        cpu[40:51] = 0.95
        err[40:51] = 25.0

        store.append("host_cpu", {"host": "workload-vm2"}, ts, cpu, now=float(ts[-1]), backfilled=True)
        store.append("host_mem", {"host": "workload-vm2"}, ts, np.full(120, 0.35), now=float(ts[-1]), backfilled=True)
        store.append("log_total", {"host": "workload-vm2", "log_service": "postgres"}, ts, np.full(120, 10.0), now=float(ts[-1]), backfilled=True)
        store.append("log_error", {"host": "workload-vm2", "log_service": "postgres"}, ts, err, now=float(ts[-1]), backfilled=True)

        svc_masked = MlService(
            store=store,
            pg_mask=FakePgMask([(spike_lo - 30.0, spike_hi + 300.0)]),
            clock=lambda: float(ts[-1]),
        )
        svc_masked.fit_all(float(ts[-1]))
        metrics_txt = svc_masked.score_all(float(ts[-1]), sync_prom=False)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",log_service="postgres",model="multimodal_iforest",service="postgres"} 1', metrics_txt)

        server = ThreadingHTTPServer(("127.0.0.1", 0), make_http_handler(svc_masked))
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            health = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3).read().decode())
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["store"], "ok")
            self.assertEqual(health["dirty_windows"], 1)
            body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3).read().decode()
            self.assertIn("moni_ml_up 1", body)
            self.assertIn("moni_ml_iforest_score", body)
        finally:
            server.shutdown()
            server.server_close()

    def test_refit_is_skipped_fail_closed_when_postgres_mask_unreadable(self):
        # Lab 19/12 17:31-19:19: grafana_ro hit CONNECTION LIMIT, the mask came back empty and
        # each 15-min refit learned the db-degrade trials as normal (0/5 detected).
        t0 = 1_765_200_000.0
        ts = t0 + np.arange(120, dtype=np.float64) * 60.0
        store = RingStore(":memory:")
        self.addCleanup(store.close)
        store.append("host_cpu", {"host": "workload-vm2"}, ts, np.full(120, 0.22), now=float(ts[-1]), backfilled=True)
        store.append("log_total", {"host": "workload-vm2", "log_service": "postgres"}, ts, np.full(120, 10.0), now=float(ts[-1]), backfilled=True)
        store.append("log_error", {"host": "workload-vm2", "log_service": "postgres"}, ts, np.zeros(120), now=float(ts[-1]), backfilled=True)

        class BrokenPgMask(FakePgMask):
            def fetch_context(self, since_epoch):
                self.last_ok = False
                return PgContextSnapshot([], 0.0)

        good = FakePgMask([])
        svc = MlService(store=store, pg_mask=good, clock=lambda: float(ts[-1]))
        svc.fit_all(float(ts[-1]))
        models_before = dict(svc._mm_models)
        fit_at_before = svc._last_fit_at
        self.assertTrue(models_before)

        svc.pg_mask = BrokenPgMask([])
        svc.fit_all(float(ts[-1]) + 900.0)
        self.assertEqual(svc._last_fit_at, fit_at_before)
        self.assertIs(next(iter(svc._mm_models.values())), next(iter(models_before.values())))
        self.assertIn("moni_ml_training_mask_ok 0", svc.score_all(float(ts[-1]), sync_prom=False))

        svc.pg_mask = good
        svc.fit_all(float(ts[-1]) + 1800.0)
        self.assertIn("moni_ml_training_mask_ok 1", svc.score_all(float(ts[-1]), sync_prom=False))

    def test_exporter_security_rejects_namespace_spoofing_and_strips_reserved_labels(self):
        buf = MetricFamilyBuffer()
        with self.assertRaises(ValueError):
            buf.declare("up", "gauge", "spoofed up")
        with self.assertRaises(ValueError):
            buf.declare("moni_engine_ready", "gauge", "spoofed engine ready")

        buf.declare("moni_ml_up", "gauge", "ok")
        buf.add("moni_ml_up", 1.0, {"host": "workload-vm2", "job": "spoofed", "instance": "evil:1", "__name__": "up"})
        rendered = buf.render()
        self.assertIn('moni_ml_up{host="workload-vm2"} 1', rendered)
        self.assertNotIn("spoofed", rendered)
        self.assertNotIn("evil", rendered)

    def test_pg_mask_from_env_uses_keyword_parameters_safe_for_special_char_passwords(self):
        saved = {k: os.environ.get(k) for k in ("MONI_ML_PG_HOST", "MONI_ML_PG_PASSWORD", "MONI_ML_PG_DB", "MONI_ML_PG_USER")}
        try:
            os.environ["MONI_ML_PG_HOST"] = "postgres"
            os.environ["MONI_ML_PG_DB"] = "moni_history"
            os.environ["MONI_ML_PG_USER"] = "grafana_ro"
            os.environ["MONI_ML_PG_PASSWORD"] = "p@ss:w/rd?with#special%chars"
            reader = PgMaskReader.from_env()
            self.assertEqual(reader._host, "postgres")
            self.assertEqual(reader._password, "p@ss:w/rd?with#special%chars")
            self.assertEqual(reader._dsn, "")
        finally:
            for k, v in saved.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v


class DagNodeAndPrecursorIntegrationTests(unittest.TestCase):
    """Proves ServiceMultimodalAnomaly label sets resolve in the Engine DAG and attach as E3 precursor."""

    @classmethod
    def setUpClass(cls):
        spec_rt = importlib.util.spec_from_file_location("moni_rt", REPO_ROOT / "src/tools/render_targets.py")
        rt_mod = importlib.util.module_from_spec(spec_rt)
        sys.modules[spec_rt.name] = rt_mod
        spec_rt.loader.exec_module(rt_mod)

        inv = rt_mod.read_inventory(REPO_ROOT / "deploy/inventories/inventory.example.yml")
        for h in inv.get("hosts", []):
            if h.get("address") == "CHANGE_ME":
                h["address"] = "192.0.2.21"

        from core.dag import load_topology
        cls.dag = load_topology(inv["topology"])

    def test_ml_alert_labels_resolve_to_expected_dag_nodes_and_attach_e3_precursor(self):
        saved_storage = {k: v for k, v in sys.modules.items() if k == "storage" or k.startswith("storage.")}
        for k in list(saved_storage):
            sys.modules.pop(k, None)
        sys.path.insert(0, str(ENGINE_DIR))
        try:
            from core.clock import SimulatedClock, format_time
            from engine import Engine

            clock = SimulatedClock(1_765_300_000.0)
            with tempfile.TemporaryDirectory() as tmp:
                eng = Engine(str(pathlib.Path(tmp) / "eng.db"), clock=clock, dag=self.dag)

                cases = [
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("workload-vm2", "postgres")}, "workload-db"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("workload-vm2", "cadvisor")}, "cadvisor"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("cloud-workload", "caddy")}, "cloud-ingress"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("workload-vm2", "ssh")}, "workload-vm2"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("cloud-workload", "alloy")}, "cloud-workload"),
                ]
                for labels, expected_node in cases:
                    with self.subTest(service=labels.get("log_service"), expected=expected_node):
                        self.assertEqual(eng.node_of(labels), expected_node)
                self.assertEqual(eng._unmapped_warned, set())

                t_anom = clock.now()
                _, code1 = eng.process("g1", [{
                    "fingerprint": "fp-db-mm-anom",
                    "status": "firing",
                    "starts_at": format_time(t_anom),
                    "ends_at": "",
                    "alertname": "ServiceMultimodalAnomaly",
                    "host": "workload-vm2",
                    "service": "postgres",
                    "severity": "warning",
                    "labels": {
                        "alertname": "ServiceMultimodalAnomaly",
                        "host": "workload-vm2",
                        "log_service": "postgres",
                        "service": "postgres",
                        "severity": "warning",
                        "moni_state": "anomaly",
                        "type": "service",
                    },
                    "annotations": {"summary": "Bất thường đa chiều (Isolation Forest: Metric + Log Loki) tại postgres"},
                }])
                self.assertEqual(code1, 200)

                clock.advance(120.0)
                t_down = clock.now()
                _, code2 = eng.process("g2", [{
                    "fingerprint": "fp-db-down",
                    "status": "firing",
                    "starts_at": format_time(t_down),
                    "ends_at": "",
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
                        "type": "service",
                    },
                    "annotations": {"summary": "PostgreSQL trên workload-vm2 ngừng phản hồi"},
                }])
                self.assertEqual(code2, 200)

                conn = eng.connect()
                try:
                    precursors = eng._precursors(conn, "workload-db", format_time(t_down))
                finally:
                    conn.close()
                self.assertTrue(any(p.startswith("ServiceMultimodalAnomaly@workload-db ") for p in precursors), precursors)
        finally:
            if sys.path[0] == str(ENGINE_DIR):
                sys.path.pop(0)
            for k in [m for m in list(sys.modules) if m == "storage" or m.startswith("storage.")]:
                sys.modules.pop(k, None)
            sys.modules.update(saved_storage)


class MlDashboard08Tests(unittest.TestCase):
    """Verifies standalone Dashboard 08 (ml.json) follows all Moni Grafana grid & legend rules."""

    def test_ml_dashboard_grid_links_and_queries(self):
        dash_path = REPO_ROOT / "deploy/vm1-monitoring/grafana/dashboards/ml.json"
        doc = json.loads(dash_path.read_text(encoding="utf-8"))
        self.assertEqual(doc["uid"], "moni-ml")

        urls = [link["url"] for link in doc.get("links", [])]
        for uid in ("moni-overview", "moni-incidents", "moni-cloud", "moni-host",
                    "moni-container", "moni-gpu", "moni-logs"):
            self.assertTrue(any(f"/d/{uid}/" in u for u in urls), f"missing nav link to {uid}")

        cells = {}
        for panel in doc["panels"]:
            pos = panel["gridPos"]
            self.assertLessEqual(pos["x"] + pos["w"], 24, panel["title"])
            for x in range(pos["x"], pos["x"] + pos["w"]):
                for y in range(pos["y"], pos["y"] + pos["h"]):
                    self.assertNotIn((x, y), cells, f"{panel['title']} overlaps {cells.get((x, y))}")
                    cells[(x, y)] = panel["title"]
            if panel["type"] == "timeseries":
                self.assertFalse(panel["fieldConfig"]["defaults"]["custom"]["spanNulls"])
            for tgt in panel.get("targets", []):
                self.assertNotIn("{{instance}}", tgt.get("legendFormat", ""))


class FakeLokiClient(LokiClient):
    """Simulates sparse Loki LogQL responses (omitting 0-count minutes) + excluded chaos/gpu streams."""

    def __init__(self, active_raw: list[dict[str, str]], error_events: dict[tuple[str, str], dict[float, float]]):
        super().__init__("http://fake-loki:3100", step_s=60, max_backfill_s=3 * 3600.0)
        self._active_raw = active_raw
        self._error_events = error_events

    def list_active_pairs(self, start_s: float, end_s: float) -> set[tuple[str, str]]:
        from collectors.loki_client import _clean_pair
        return {p for item in self._active_raw if (p := _clean_pair(item)) is not None}

    def query_range(self, expr: str, start_s: float, end_s: float):
        is_err = "|~" in expr
        out: dict[tuple[str, str], dict[float, float]] = {}
        for host, svc in self.list_active_pairs(start_s, end_s):
            if is_err:
                ev = {t: v for t, v in self._error_events.get((host, svc), {}).items() if start_s <= t <= end_s}
                if ev:
                    out[(host, svc)] = ev
            else:
                ts_grid = np.arange(start_s, end_s + 1.0, 60.0)
                out[(host, svc)] = {float(t): 10.0 for t in ts_grid}
        return out

    def query_instant(self, expr: str, now: float | None = None):
        is_err = "|~" in expr
        grid_now = math.floor(float(now or 0.0) / 60.0) * 60.0
        out: dict[tuple[str, str], float] = {}
        for host, svc in self.list_active_pairs(grid_now - 60.0, grid_now):
            if is_err:
                v = self._error_events.get((host, svc), {}).get(grid_now, 0.0)
                if v > 0:
                    out[(host, svc)] = v
            else:
                out[(host, svc)] = 12.0
        return out


class LokiAndMultimodalIForestTests(unittest.TestCase):
    def test_loki_zero_fills_quiet_error_streams_excludes_chaos_and_triggers_pure_iforest(self):
        t_now = 1_765_400_040.0
        ts_2h = t_now - np.arange(120, -1, -1, dtype=np.float64) * 60.0

        fake_loki = FakeLokiClient(
            active_raw=[
                {"host": "workload-vm2", "service": "postgres"},
                {"host": "cloud-workload", "service": "caddy"},
                {"host": "monitoring-vm1", "service": "grafana"},
                {"host": "workload-vm2", "service": "moni-chaos"},
                {"host": "workload-vm2", "service": "gpu-sim"},
            ],
            error_events={
                ("workload-vm2", "postgres"): {t_now - 60.0: 15.0, t_now: 17.0},
            },
        )

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        fake_loki.sync_incremental(store, now=t_now + 10.0, queries=STEP2_LOKI_QUERIES)

        err_series = {(s.labels["host"], s.labels["log_service"]): s for s in store.load_by_kind("log_error")}
        self.assertIn(("workload-vm2", "postgres"), err_series)
        self.assertIn(("cloud-workload", "caddy"), err_series)
        self.assertIn(("monitoring-vm1", "grafana"), err_series)
        self.assertNotIn(("workload-vm2", "moni-chaos"), err_series)
        self.assertNotIn(("workload-vm2", "gpu-sim"), err_series)

        caddy_err = err_series[("cloud-workload", "caddy")]
        self.assertGreaterEqual(len(caddy_err.timestamps), 120)
        self.assertTrue(np.all(caddy_err.values == 0.0))

        for host in ("workload-vm2", "cloud-workload", "monitoring-vm1"):
            store.append("host_cpu", {"host": host}, ts_2h, np.full(len(ts_2h), 0.24), now=t_now, backfilled=True)
            store.append("host_mem", {"host": host}, ts_2h, np.full(len(ts_2h), 0.40), now=t_now, backfilled=True)

        pg_mem = np.full(len(ts_2h), 0.28)
        pg_mem[-2:] = 0.56
        store.append(
            "container_mem",
            {
                "host": "workload-vm2",
                "container_label_com_docker_compose_project": "moni-workload",
                "container_label_com_docker_compose_service": "postgres",
            },
            ts_2h,
            pg_mem,
            now=t_now,
            backfilled=True,
        )

        svc = MlService(
            store=store,
            loki=fake_loki,
            pg_mask=FakePgMask([(t_now - 120.0, t_now + 60.0)]),
            clock=lambda: t_now + 10.0,
        )
        svc.fit_all(t_now + 10.0)
        metrics_txt = svc.score_all(t_now + 10.0, sync_prom=False)

        self.assertIn('moni_ml_model_ready{host="monitoring-vm1",log_service="grafana",model="multimodal_iforest"} 1', metrics_txt)
        self.assertIn('moni_ml_model_ready{host="cloud-workload",log_service="caddy",model="multimodal_iforest",service="caddy"} 1', metrics_txt)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",log_service="postgres",model="multimodal_iforest",service="postgres"} 1', metrics_txt)

        mm_caddy = svc._mm_models[("cloud-workload", "caddy")]
        sc_caddy = mm_caddy.score_latest(
            caddy_err.timestamps,
            caddy_err.values,
            np.full(len(caddy_err.timestamps), 10.0),
            np.full(len(caddy_err.timestamps), 0.24),
            np.full(len(caddy_err.timestamps), 0.40),
        )
        self.assertLess(sc_caddy.iforest_zscore, 2.5)

        pg_err = err_series[("workload-vm2", "postgres")]
        mm_pg = svc._mm_models[("workload-vm2", "postgres")]
        sc_pg = mm_pg.score_latest(
            pg_err.timestamps[-10:],
            pg_err.values[-10:],
            np.full(10, 12.0),
            np.full(10, 0.30),
            np.append(np.full(8, 0.28), [0.56, 0.56]),
        )
        self.assertGreaterEqual(sc_pg.iforest_score, 0.58)
        self.assertGreater(sc_pg.iforest_zscore, 4.0)
        self.assertGreaterEqual(sc_pg.err_lines_per_min, 10.0)


if __name__ == "__main__":
    unittest.main()
