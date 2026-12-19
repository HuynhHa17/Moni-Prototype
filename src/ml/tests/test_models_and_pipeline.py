"""Unit tests for Moni-ML Step 1 models, service-addition adaptation, security hardening, and DAG E3."""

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
from models.forecaster import FourierSeasonalModel, TheilSenConfig, TheilSenForecaster  # noqa: E402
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
        t0 = 1_765_100_040.0  # intentionally off-minute to verify 60s grid snapping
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

                # Mid-minute 30s tick must NOT insert an extra 30s sample or distort 60s grid spacing
                fake_prom.sync_incremental(store, now=t_boot + 30.0, queries=(spec,))
                after_30s = store.load_by_kind("host_cpu")[0].timestamps
                self.assertTrue(np.all(np.diff(after_30s) == 60.0))
                self.assertAlmostEqual(float(after_30s[-1]), t_boot)

                # Next 2-minute tick pulls completed minutes [t_boot .. t_boot + 60s] and live head at t_boot + 120s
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
        t_min = 1_765_100_040.0  # exact 60s multiple (1765100040 % 60 == 0)
        hist_ts = t_min - np.arange(120, 0, -1, dtype=np.float64) * 60.0
        hist_temp = np.full(len(hist_ts), 42.0)

        spec = QuerySpec(
            kind="gpu_temp",
            expr='avg_over_time(DCGM_FI_DEV_GPU_TEMP{job="gpu"}[1m])',
            live_expr='DCGM_FI_DEV_GPU_TEMP{job="gpu"}',
            keep_labels=("host", "gpu", "service"),
        )
        # Simulate rising GPU temperature every 15s during overheat ramp
        live_ts = np.array([t_min - 40.0, t_min + 15.0, t_min + 45.0, t_min + 75.0, t_min + 105.0])
        live_temp = np.array([50.0, 68.0, 74.0, 80.0, 84.0])
        range_ts = np.append(hist_ts, [t_min - 40.0, t_min, t_min + 60.0])
        range_temp = np.append(hist_temp, [48.0, 65.0, 76.0])

        fake_prom = FakePromClient({
            spec.expr: [({"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, range_ts, range_temp)],
            spec.live_expr: [({"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, live_ts, live_temp)],
        })

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        store.append("gpu_temp", {"host": "workload-vm2", "gpu": "0", "service": "gpu-sim"}, hist_ts, hist_temp, now=t_min, backfilled=True)
        # Inject legacy off-grid watermark ending in :20 (t_min - 40s)
        store.set_query_watermark("gpu_temp", t_min - 40.0)

        tail_values = []
        for tick in (t_min + 15.0, t_min + 45.0, t_min + 75.0, t_min + 105.0):
            fake_prom.sync_incremental(store, now=tick, queries=(spec,))
            s = store.load_by_kind("gpu_temp")[0]
            self.assertEqual(store.query_watermark("gpu_temp") % 60.0, 0.0)
            tail_values.append(float(s.values[-1]))

        # Tail value must rise monotonically [68, 74, 80, 84] without dipping back to stale range averages
        self.assertEqual(tail_values, [68.0, 74.0, 80.0, 84.0])

    def test_late_joining_host_after_vpn_cut_gets_full_48h_backfill(self):
        t0 = 1_765_100_040.0
        ts = np.floor((t0 + np.arange(0, 30 * 60, dtype=np.float64) * 60.0) / 60.0) * 60.0
        vm1_ys = np.full(len(ts), 0.15)
        ec2_ys = np.full(len(ts), 0.25)

        spec = QuerySpec("host_cpu", "cpu_expr", ("host",))
        # At boot, VPN is cut so only monitoring-vm1 is returned
        fake_prom = FakePromClient({"cpu_expr": [({"host": "monitoring-vm1"}, ts, vm1_ys)]})

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        t_boot = float(ts[-3])
        fake_prom.sync_incremental(store, now=t_boot, queries=(spec,))
        self.assertEqual([s.labels["host"] for s in store.load_by_kind("host_cpu")], ["monitoring-vm1"])

        # 2 minutes later, VPN reconnects and cloud-workload appears with 30h history in Prometheus
        fake_prom.series_data["cpu_expr"].append(({"host": "cloud-workload"}, ts, ec2_ys))
        fake_prom.sync_incremental(store, now=float(ts[-1]), queries=(spec,))

        by_host = {s.labels["host"]: s for s in store.load_by_kind("host_cpu")}
        self.assertIn("cloud-workload", by_host)
        self.assertTrue(by_host["cloud-workload"].backfilled)
        # Full 30h history recovered (1800 points), not just the 2 delta points!
        self.assertEqual(len(by_host["cloud-workload"].timestamps), len(ts))


class ServiceAdditionAndStepChangeTests(unittest.TestCase):
    def test_diurnal_model_stays_locked_under_18h_span_preventing_day1_morning_false_alarm(self):
        t0 = 1_765_200_000.0
        # 6 hours from 3 AM (5% CPU) to 9 AM (30% CPU): < 18h span -> must stay ready=False
        ts_6h = t0 + np.arange(360, dtype=np.float64) * 60.0
        ys_6h = np.where(np.arange(360) < 240, 0.05, 0.30)
        fm = FourierSeasonalModel()
        self.assertFalse(fm.fit(ts_6h, ys_6h))
        self.assertFalse(fm.ready)

    def test_new_service_addition_resets_host_baseline_instead_of_firing_false_anomaly(self):
        t0 = 1_765_200_000.0
        # 30 hours of host CPU history: 20% before hour 28, then jumps permanently to 50% when a new service is deployed
        ts = t0 + np.arange(30 * 60, dtype=np.float64) * 60.0
        deploy_idx = 28 * 60
        deploy_ts = float(ts[deploy_idx])
        cpu_vals = np.where(np.arange(len(ts)) < deploy_idx, 0.20, 0.50)

        store = RingStore(":memory:")
        self.addCleanup(store.close)
        store.append("host_cpu", {"host": "workload-vm2"}, ts, cpu_vals, now=float(ts[-1]), backfilled=True)
        # Pre-existing container (started at t0)
        store.append(
            "container_mem",
            {
                "host": "workload-vm2",
                "container_label_com_docker_compose_project": "moni-workload",
                "container_label_com_docker_compose_service": "postgres",
            },
            ts,
            np.full(len(ts), 0.35),
            now=float(ts[-1]),
            backfilled=True,
        )
        # Brand-new container service added at hour 28 (backfilled=True, but first_seen_ts = deploy_ts)
        store.append(
            "container_mem",
            {
                "host": "workload-vm2",
                "container_label_com_docker_compose_project": "moni-workload",
                "container_label_com_docker_compose_service": "new-worker",
            },
            ts[deploy_idx:],
            np.full(len(ts) - deploy_idx, 0.40),
            now=float(ts[-1]),
            backfilled=True,
        )

        svc = MlService(store=store, clock=lambda: float(ts[-1]))
        svc.fit_all(float(ts[-1]))
        metrics_txt = svc.score_all(float(ts[-1]), sync_prom=False)

        # Host baseline was automatically reset at deploy_ts + 600s -> enters re-learning (model_ready=0), NO false alarm!
        self.assertIn("moni_ml_host_baseline_reset_timestamp_seconds{host=\"workload-vm2\"}", metrics_txt)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",model="cpu_seasonal"} 0', metrics_txt)
        self.assertNotIn("moni_ml_cpu_seasonal_zscore{", metrics_txt)

    def test_step_change_docker_pull_and_container_startup_warmup_do_not_fire_false_eta(self):
        t0 = 1_765_200_000.0
        # 1. Disk step-change: sits at 40% for 8m, jumps to 58% when pulling a Docker image, then stays ~58% (+tiny log write) for 7m
        ts_16m = t0 + np.arange(16, dtype=np.float64) * 60.0
        disk_step = np.array(
            [0.400, 0.4001, 0.4002, 0.4003, 0.4004, 0.4005, 0.4006, 0.4007,
             0.580, 0.5801, 0.5801, 0.5802, 0.5802, 0.5803, 0.5803, 0.5804],
            dtype=np.float64,
        )
        fc = TheilSenForecaster(TheilSenConfig(floor_value=0.30))
        res_step = fc.predict_at(ts_16m, disk_step, target=1.0)
        self.assertTrue(math.isinf(res_step.eta_seconds), f"step-then-flat produced false ETA: {res_step}")

        # By contrast, an active continuous disk fill across the whole 16m window gives a finite accurate ETA
        disk_ramp = 0.40 + 0.025 * np.arange(16, dtype=np.float64)
        res_ramp = fc.predict_at(ts_16m, disk_ramp, target=1.0)
        self.assertTrue(math.isfinite(res_ramp.eta_seconds))

        # 2. Container startup warm-up (< 15m uptime): steep RAM rise during JVM/DB boot must hold model_ready=0
        store = RingStore(":memory:")
        self.addCleanup(store.close)
        ts_10m = t0 + np.arange(10, dtype=np.float64) * 60.0
        ctn_lbl = {
            "host": "workload-vm2",
            "container_label_com_docker_compose_project": "moni-workload",
            "container_label_com_docker_compose_service": "postgres",
        }
        store.append("container_mem", ctn_lbl, ts_10m, np.linspace(0.20, 0.72, 10), now=float(ts_10m[-1]), backfilled=True)
        store.append("container_start", ctn_lbl, [float(ts_10m[-1])], [float(ts_10m[0])], now=float(ts_10m[-1]), backfilled=True)

        svc = MlService(store=store, clock=lambda: float(ts_10m[-1]))
        metrics_warmup = svc.score_all(float(ts_10m[-1]), sync_prom=False)
        self.assertIn(
            'moni_ml_model_ready{container_label_com_docker_compose_project="moni-workload",'
            'container_label_com_docker_compose_service="postgres",host="workload-vm2",'
            'model="container_memory_exhaustion"} 0',
            metrics_warmup,
        )
        self.assertNotIn("moni_ml_container_memory_exhaustion_eta_seconds{", metrics_warmup)


class MlServiceAndSecurityHardeningTests(unittest.TestCase):
    def test_cold_start_emits_model_ready_zero_then_unlocks_at_24h_and_masks_test_windows(self):
        t0 = 1_765_200_000.0
        store = RingStore(":memory:")
        self.addCleanup(store.close)

        # Populate 26 hours (> 18h diurnal requirement) with a 98% demo.sh spike at [10h, 11h]
        full_ts = t0 + np.arange(26 * 60, dtype=np.float64) * 60.0
        vals = np.full(len(full_ts), 0.22, dtype=np.float64)
        spike_lo, spike_hi = float(full_ts[10 * 60]), float(full_ts[11 * 60])
        vals[10 * 60 : 11 * 60 + 1] = 0.98
        store.append("host_cpu", {"host": "workload-vm2"}, full_ts, vals, now=float(full_ts[-1]), backfilled=True)

        # Populate GPU idle fan fault at tail
        u_vals = np.where((np.arange(len(full_ts)) // 30) % 2 == 0, 80.0, 2.0)
        g_temp = 32.0 + 0.5 * u_vals
        g_temp[-3:] = [52.0, 56.0, 60.0]
        u_vals[-3:] = 2.0
        store.append("gpu_util", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, full_ts, u_vals, now=float(full_ts[-1]), backfilled=True)
        store.append("gpu_temp", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, full_ts, g_temp, now=float(full_ts[-1]), backfilled=True)

        svc_masked = MlService(
            store=store,
            pg_mask=FakePgMask([(spike_lo - 30.0, spike_hi + 300.0)]),
            clock=lambda: float(full_ts[-1]),
        )
        svc_masked.fit_all(float(full_ts[-1]))
        metrics_txt = svc_masked.score_all(float(full_ts[-1]), sync_prom=False)

        self.assertIn('moni_ml_model_ready{host="workload-vm2",model="cpu_seasonal"} 1', metrics_txt)
        cpu_model = next(iter(svc_masked._cpu_models.values()))
        self.assertAlmostEqual(float(cpu_model.expected_at(np.array([float(full_ts[-1])]))[0]), 0.22, delta=0.03)
        self.assertIn('moni_ml_gpu_temp_residual_zscore{gpu="0",host="workload-vm2",service="gpu-sim"}', metrics_txt)

        # Verify HTTP /health (including SQLite check) and /metrics endpoints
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
        finally:
            server.shutdown()
            server.server_close()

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
    """Proves every ML alert label set resolves in the Engine DAG and attaches as E3 precursor."""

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
                    ({"alertname": "DiskExhaustionForecast", "host": "workload-vm2", "mountpoint": "/mnt/moni-disktest"}, "workload-vm2"),
                    ({"alertname": "MemoryExhaustionForecast", "host": "workload-vm2"}, "workload-vm2"),
                    ({"alertname": "ContainerMemoryExhaustionForecast", "host": "workload-vm2", "container_label_com_docker_compose_service": "postgres"}, "workload-db"),
                    ({"alertname": "ContainerMemoryExhaustionForecast", "host": "workload-vm2", "container_label_com_docker_compose_service": "alloy"}, "workload-vm2"),
                    ({"alertname": "CloudCreditExhaustionForecast", "host": "cloud-workload", "node": "cloud-workload"}, "cloud-workload"),
                    ({"alertname": "HttpLatencyAnomaly", "host": "cloud-workload", "service": "cloud-ingress", "path": "public"}, "cloud-ingress"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("workload-vm2", "postgres")}, "workload-db"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("cloud-workload", "caddy")}, "cloud-ingress"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("workload-vm2", "ssh")}, "workload-vm2"),
                    ({"alertname": "ServiceMultimodalAnomaly", **_multimodal_dag_labels("cloud-workload", "alloy")}, "cloud-workload"),
                ]
                for labels, expected_node in cases:
                    with self.subTest(alert=labels["alertname"], expected=expected_node):
                        self.assertEqual(eng.node_of(labels), expected_node)
                self.assertEqual(eng._unmapped_warned, set())

                # Real non-GPU E3 precursor chain: ServiceMultimodalAnomaly@workload-db -> WorkloadDatabaseDown@workload-db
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
                    "annotations": {"summary": "Bất thường đa chiều (Metric + Log Loki) tại postgres"},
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


class Step2LokiAndMultimodalIForestTests(unittest.TestCase):
    def test_loki_zero_fills_quiet_error_streams_excludes_chaos_and_triggers_multimodal_iforest(self):
        t_now = 1_765_400_040.0  # exact 60s grid point
        ts_2h = t_now - np.arange(120, -1, -1, dtype=np.float64) * 60.0

        fake_loki = FakeLokiClient(
            active_raw=[
                {"host": "workload-vm2", "service": "postgres"},
                {"host": "cloud-workload", "service": "caddy"},
                {"host": "monitoring-vm1", "service": "grafana"},
                {"host": "workload-vm2", "service": "moni-chaos"},  # MUST be excluded (anti-leakage)
                {"host": "workload-vm2", "service": "gpu-sim"},     # MUST be excluded (simulated device)
            ],
            error_events={
                # Postgres is completely quiet (0 errors/min) for 2 hours, then emits 16 ERROR lines/min at tail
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

        # Quiet caddy stream was densely zero-filled across the 3h backfill window (>= 45 min required)
        caddy_err = err_series[("cloud-workload", "caddy")]
        self.assertGreaterEqual(len(caddy_err.timestamps), 120)
        self.assertTrue(np.all(caddy_err.values == 0.0))

        # Populate host CPU & container memory on workload-vm2 (moderate 56% RAM at tail, below 70% static rule)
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

        # Mask out the active tail fault window during fit so training uses clean history
        svc = MlService(
            store=store,
            loki=fake_loki,
            pg_mask=FakePgMask([(t_now - 120.0, t_now + 60.0)]),
            clock=lambda: t_now + 10.0,
        )
        svc.fit_all(t_now + 10.0)
        metrics_txt = svc.score_all(t_now + 10.0, sync_prom=False)

        # All 3 hosts (VM1, VM2, EC2) have multimodal_iforest ready=1
        self.assertIn('moni_ml_model_ready{host="monitoring-vm1",log_service="grafana",model="multimodal_iforest"} 1', metrics_txt)
        self.assertIn('moni_ml_model_ready{host="cloud-workload",log_service="caddy",model="multimodal_iforest",service="caddy"} 1', metrics_txt)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",log_service="postgres",model="multimodal_iforest",service="postgres"} 1', metrics_txt)

        # Quiet caddy service stays well below 4.5 threshold, while degraded postgres exceeds 4.5
        mm_caddy = svc._mm_models[("cloud-workload", "caddy")]
        sc_caddy = mm_caddy.score_latest(caddy_err.timestamps, caddy_err.values, np.full(len(caddy_err.timestamps), 10.0), np.full(len(caddy_err.timestamps), 0.24), np.full(len(caddy_err.timestamps), 0.40))
        self.assertLess(sc_caddy.multimodal_zscore, 2.5)

        pg_err = err_series[("workload-vm2", "postgres")]
        mm_pg = svc._mm_models[("workload-vm2", "postgres")]
        sc_pg = mm_pg.score_latest(pg_err.timestamps[-10:], pg_err.values[-10:], np.full(10, 12.0), np.full(10, 0.30), np.append(np.full(8, 0.28), [0.56, 0.56]))
        self.assertGreater(sc_pg.multimodal_zscore, 4.5)
        self.assertGreaterEqual(sc_pg.err_lines_per_min, 10.0)


if __name__ == "__main__":
    unittest.main()


class OlsForecasterTests(unittest.TestCase):
    """ML-06: walk-forward Moni-NAB 19/12 (reproducible): Step 2 with predict_linear 75.0 vs
    Step 2 with Theil-Sen 54.6. RAM, disk and container forecasts switch to OLS over 15m
    (PromQL predict_linear), keeping a tail check so a one-off step does not forecast a fill."""

    def setUp(self):
        from models.forecaster import OlsExhaustionForecaster
        self.fc = OlsExhaustionForecaster(floor_value=0.30)
        self.t0 = 1_765_200_000.0
        self.ts = self.t0 + np.arange(16, dtype=np.float64) * 60.0

    def test_steady_ramp_gives_the_predict_linear_eta(self):
        ramp = 0.40 + 0.025 * np.arange(16, dtype=np.float64)
        res = self.fc.predict_at(self.ts, ramp, target=1.0)
        self.assertTrue(res.ready)
        # 0.775 now, 0.025 per minute -> 9 minutes
        self.assertAlmostEqual(res.eta_seconds, 540.0, delta=5.0)

    def test_step_then_flat_is_not_a_fill(self):
        step = np.array([0.400] * 8 + [0.580] * 8, dtype=np.float64) + np.arange(16) * 1e-5
        res = self.fc.predict_at(self.ts, step, target=1.0)
        self.assertTrue(math.isinf(res.eta_seconds), res)

    def test_too_few_points_is_not_ready(self):
        res = self.fc.predict_at(self.ts[:4], 0.5 + 0.02 * np.arange(4), target=1.0)
        self.assertFalse(res.ready)

    def test_service_uses_ols_for_disk_ram_container_and_theil_sen_for_slow_creeps(self):
        from models.forecaster import OlsExhaustionForecaster
        store = RingStore(":memory:")
        self.addCleanup(store.close)
        svc = MlService(store=store, clock=lambda: self.t0)
        for name in ("_disk_fc", "_mem_fc", "_ctn_fc"):
            self.assertIsInstance(getattr(svc, name), OlsExhaustionForecaster, name)
        for name in ("_tsdb_fc", "_credit_fc"):
            self.assertIsInstance(getattr(svc, name), TheilSenForecaster, name)

    def test_env_switch_restores_theil_sen(self):
        import os
        store = RingStore(":memory:")
        self.addCleanup(store.close)
        os.environ["MONI_ML_FORECASTER"] = "theil_sen"
        try:
            svc = MlService(store=store, clock=lambda: self.t0)
        finally:
            del os.environ["MONI_ML_FORECASTER"]
        self.assertIsInstance(svc._disk_fc, TheilSenForecaster)

    def test_eval_variant_scores_the_production_forecaster(self):
        from pathlib import Path
        cli = (Path(__file__).resolve().parents[1] / "eval" / "cli.py").read_text(encoding="utf-8")
        self.assertIn("OlsExhaustionForecaster", cli)
