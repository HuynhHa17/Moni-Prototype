"""Unit tests for Moni-ML Step 1 models, incremental RingStore, HTTP endpoint, and DAG E3 integration."""

from __future__ import annotations

import importlib.util
import json
import math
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

from app import MlService, ThreadingHTTPServer, make_http_handler  # noqa: E402
from collectors.pg_mask import PgMaskReader, build_clean_mask  # noqa: E402
from collectors.prom_client import PromClient, QuerySpec  # noqa: E402
from models.forecaster import FourierSeasonalModel, TheilSenConfig, TheilSenForecaster  # noqa: E402
from models.residual import FirstOrderResidualModel, ResidualConfig  # noqa: E402
from storage.ring_store import RingStore  # noqa: E402


class FakePgMask(PgMaskReader):
    def __init__(self, windows: list[tuple[float, float]]):
        super().__init__("")
        self._fixed = windows

    def fetch_dirty_windows(self, since_epoch: float) -> list[tuple[float, float]]:
        return list(self._fixed)


class FakePromClient(PromClient):
    """Records query_range windows so tests can prove incremental delta pulls."""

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
        t0 = 1_765_100_000.0
        # 52 hours of 1m samples -> older 4 hours must be pruned by 48h cap
        ts = t0 + np.arange(0, 52 * 60, dtype=np.float64) * 60.0
        ys = np.linspace(0.2, 0.5, len(ts))

        spec = QuerySpec("host_cpu", "node:cpu_usage_ratio:rate2m", ("host",))
        fake_prom = FakePromClient({"node:cpu_usage_ratio:rate2m": [({"host": "workload-vm2"}, ts, ys)]})

        with tempfile.TemporaryDirectory() as tmp:
            store = RingStore(pathlib.Path(tmp) / "series.sqlite", retention_s=48 * 3600.0)
            try:
                # 1. Cold boot at hour 50: pulls [hour 2 .. hour 50]
                t_boot = float(ts[50 * 60])
                fake_prom.sync_incremental(store, now=t_boot, queries=(spec,))
                initial_calls = len(fake_prom.range_calls)
                self.assertGreaterEqual(initial_calls, 1)

                stored = store.load_by_kind("host_cpu")
                self.assertEqual(len(stored), 1)
                self.assertLessEqual(t_boot - float(stored[0].timestamps[0]), 48 * 3600.0 + 1.0)

                # 2. Next tick 2 minutes later: pulls ONLY the 2-minute delta [t_boot + 60s .. t_boot + 120s]
                fake_prom.range_calls.clear()
                t_next = t_boot + 120.0
                fake_prom.sync_incremental(store, now=t_next, queries=(spec,))
                self.assertEqual(len(fake_prom.range_calls), 1)
                _, delta_start, delta_end = fake_prom.range_calls[0]
                self.assertAlmostEqual(delta_start, t_boot + 60.0)
                self.assertAlmostEqual(delta_end, t_next)
            finally:
                store.close()


class MlServiceAndHttpTests(unittest.TestCase):
    def test_cold_start_emits_model_ready_zero_then_unlocks_and_masks_test_windows(self):
        t0 = 1_765_200_000.0
        store = RingStore(":memory:")
        self.addCleanup(store.close)

        # Only 10 samples (< min_train_samples): cold start must emit moni_ml_model_ready=0
        short_ts = t0 + np.arange(10, dtype=np.float64) * 60.0
        store.append("host_cpu", {"host": "workload-vm2"}, short_ts, np.full(10, 0.25), now=float(short_ts[-1]))
        svc = MlService(store=store, clock=lambda: float(short_ts[-1]))
        svc.fit_all(float(short_ts[-1]))
        cold_metrics = svc.score_all(float(short_ts[-1]), sync_prom=False)
        self.assertIn('moni_ml_model_ready{host="workload-vm2",model="cpu_seasonal"} 0', cold_metrics)
        self.assertNotIn("moni_ml_cpu_seasonal_zscore{", cold_metrics)

        # Populate 6 hours with a huge 98% demo.sh spike at [2h, 3h], masked by PgMaskReader
        full_ts = t0 + np.arange(360, dtype=np.float64) * 60.0
        vals = np.full(360, 0.22, dtype=np.float64)
        spike_lo, spike_hi = float(full_ts[120]), float(full_ts[180])
        vals[120:181] = 0.98
        store.append("host_cpu", {"host": "workload-vm2"}, full_ts, vals, now=float(full_ts[-1]))

        # Also populate GPU idle fan fault at tail after 3h of normal operation
        u_vals = np.where((np.arange(360) // 30) % 2 == 0, 80.0, 2.0)
        g_temp = 32.0 + 0.5 * u_vals
        g_temp[-3:] = [52.0, 56.0, 60.0]  # fan broken while util=2% (expected ~33C)
        u_vals[-3:] = 2.0
        store.append("gpu_util", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, full_ts, u_vals, now=float(full_ts[-1]))
        store.append("gpu_temp", {"host": "workload-vm2", "gpu": "0", "service": "gpu-0"}, full_ts, g_temp, now=float(full_ts[-1]))

        svc_masked = MlService(
            store=store,
            pg_mask=FakePgMask([(spike_lo - 30.0, spike_hi + 300.0)]),
            clock=lambda: float(full_ts[-1]),
        )
        svc_masked.fit_all(float(full_ts[-1]))
        metrics_txt = svc_masked.score_all(float(full_ts[-1]), sync_prom=False)

        self.assertIn('moni_ml_model_ready{host="workload-vm2",model="cpu_seasonal"} 1', metrics_txt)
        # Expected CPU baseline stays near 0.22 (uncorrupted by the 0.98 test spike)
        cpu_model = next(iter(svc_masked._cpu_models.values()))
        self.assertAlmostEqual(float(cpu_model.expected_at(np.array([float(full_ts[-1])]))[0]), 0.22, delta=0.03)
        # GPU thermal residual carries service="gpu-sim" and strongly positive z-score
        self.assertIn('moni_ml_gpu_temp_residual_zscore{gpu="0",host="workload-vm2",service="gpu-sim"}', metrics_txt)

        # Verify HTTP /health and /metrics endpoints
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_http_handler(svc_masked))
        port = server.server_address[1]
        th = threading.Thread(target=server.serve_forever, daemon=True)
        th.start()
        try:
            health = json.loads(urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=3).read().decode())
            self.assertEqual(health["status"], "ok")
            self.assertEqual(health["dirty_windows"], 1)
            body = urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=3).read().decode()
            self.assertIn("moni_ml_up 1", body)
        finally:
            server.shutdown()
            server.server_close()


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

                # 1. Verify exact DAG node mapping for every Step 1 ML alert family
                cases = [
                    ({"alertname": "GpuThermalAnomaly", "host": "workload-vm2", "gpu": "0", "service": "gpu-sim"}, "gpu-0"),
                    ({"alertname": "DiskExhaustionForecast", "host": "workload-vm2", "mountpoint": "/mnt/moni-disktest"}, "workload-vm2"),
                    ({"alertname": "MemoryExhaustionForecast", "host": "workload-vm2"}, "workload-vm2"),
                    ({"alertname": "ContainerMemoryExhaustionForecast", "host": "workload-vm2", "container_label_com_docker_compose_service": "postgres"}, "workload-db"),
                    ({"alertname": "ContainerMemoryExhaustionForecast", "host": "workload-vm2", "container_label_com_docker_compose_service": "alloy"}, "workload-vm2"),
                    ({"alertname": "CloudCreditExhaustionForecast", "host": "cloud-workload", "node": "cloud-workload"}, "cloud-workload"),
                ]
                for labels, expected_node in cases:
                    with self.subTest(alert=labels["alertname"], expected=expected_node):
                        self.assertEqual(eng.node_of(labels), expected_node)

                # 2. Verify E3 Precursor folding: GpuThermalAnomaly fires 2 minutes before GpuLost
                t_anom = clock.now()
                _, code1 = eng.process("g1", [{
                    "fingerprint": "fp-gpu-ml-anom",
                    "status": "firing",
                    "starts_at": format_time(t_anom),
                    "ends_at": "",
                    "alertname": "GpuThermalAnomaly",
                    "host": "workload-vm2",
                    "service": "gpu-sim",
                    "severity": "warning",
                    "labels": {
                        "alertname": "GpuThermalAnomaly",
                        "host": "workload-vm2",
                        "gpu": "0",
                        "service": "gpu-sim",
                        "severity": "warning",
                        "moni_state": "anomaly",
                        "type": "service",
                    },
                    "annotations": {"summary": "GPU 0 nóng bất thường so với mức tải"},
                }])
                self.assertEqual(code1, 200)

                clock.advance(120.0)
                t_down = clock.now()
                _, code2 = eng.process("g2", [{
                    "fingerprint": "fp-gpu-lost",
                    "status": "firing",
                    "starts_at": format_time(t_down),
                    "ends_at": "",
                    "alertname": "GpuLost",
                    "host": "workload-vm2",
                    "service": "gpu-0",
                    "severity": "critical",
                    "labels": {
                        "alertname": "GpuLost",
                        "host": "workload-vm2",
                        "gpu": "0",
                        "service": "gpu-0",
                        "severity": "critical",
                        "moni_state": "down",
                        "type": "service",
                    },
                    "annotations": {"summary": "GPU 0 biến mất"},
                }])
                self.assertEqual(code2, 200)

                conn = eng.connect()
                try:
                    precursors = eng._precursors(conn, "gpu-0", format_time(t_down))
                finally:
                    conn.close()
                self.assertTrue(any(p.startswith("GpuThermalAnomaly@gpu-0 ") for p in precursors), precursors)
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


if __name__ == "__main__":
    unittest.main()
