"""Moni-ML HTTP scorer & forecaster service (:8082, Step 1: Residual + Theil-Sen + Fourier).

Two asynchronous responsibilities on a modest CPU/RAM footprint:
1. **Score loop (every 30s)**: pulls only incremental delta samples into ``/data/series.sqlite``
   (capped at 48h @ 1m), evaluates fitted models + robust Theil-Sen Time-to-Exhaustion,
   and updates the thread-safe ``/metrics`` snapshot.
2. **Clean-fit loop (every 15m)**: queries ``test_window_ranges`` and ``incidents`` from
   PostgreSQL (read-only ``grafana_ro``) to mask out ``demo.sh`` trials and outages before
   re-fitting ``FirstOrderResidualModel`` and ``FourierSeasonalModel``.
"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
import threading
import time
from typing import Callable, Mapping
import numpy as np

from collectors.pg_mask import PgMaskReader, build_clean_mask
from collectors.prom_client import PromClient
from models.forecaster import (
    FourierConfig,
    FourierSeasonalModel,
    TheilSenConfig,
    TheilSenForecaster,
)
from models.residual import FirstOrderResidualModel, ResidualConfig
from storage.ring_store import DEFAULT_RETENTION_S, RingStore, StoredSeries

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("moni_ml")

STALE_SERIES_S = 180.0  # suppress predictions when a target has had no samples for > 3m


def _esc_label(val: str) -> str:
    return str(val).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _fmt_labels(labels: Mapping[str, str]) -> str:
    if not labels:
        return ""
    inner = ",".join(f'{k}="{_esc_label(v)}"' for k, v in sorted(labels.items()))
    return "{" + inner + "}"


def _fmt_prom_float(val: float) -> str | None:
    if math.isnan(val):
        return None
    if math.isinf(val):
        return "+Inf" if val > 0 else "-Inf"
    return f"{val:.6g}"


class MetricFamilyBuffer:
    """Builds valid Prometheus text exposition format (0.0.4)."""

    def __init__(self) -> None:
        self._meta: dict[str, tuple[str, str]] = {}
        self._samples: dict[str, list[tuple[dict[str, str], str]]] = {}

    def declare(self, name: str, mtype: str, help_text: str) -> None:
        self._meta.setdefault(name, (mtype, help_text))
        self._samples.setdefault(name, [])

    def add(self, name: str, value: float, labels: Mapping[str, str] | None = None) -> None:
        rendered = _fmt_prom_float(float(value))
        if rendered is None:
            return
        self._samples.setdefault(name, []).append((dict(labels or {}), rendered))

    def render(self) -> str:
        lines: list[str] = []
        for name, (mtype, help_text) in self._meta.items():
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")
            for lbls, val_str in self._samples.get(name, []):
                lines.append(f"{name}{_fmt_labels(lbls)} {val_str}")
        return "\n".join(lines) + "\n"


def _gpu_dag_labels(raw: Mapping[str, str]) -> dict[str, str]:
    """Normalize GPU labels so Engine.node_of() resolves directly to DAG node gpu-<n>."""
    host = raw.get("host", "workload-vm2")
    gpu = raw.get("gpu", "0")
    # Default GPU 0 carries service="gpu-sim" (alias of DAG node gpu-0 in inventory.yml & COMPONENTS.md)
    svc = "gpu-sim" if gpu == "0" else raw.get("service", f"gpu-{gpu}")
    return {"host": host, "gpu": gpu, "service": svc}


class MlService:
    """Core stateful ML pipeline decoupling fit/score cycles from HTTP scrapes."""

    def __init__(
        self,
        store: RingStore,
        prom: PromClient | None = None,
        pg_mask: PgMaskReader | None = None,
        clock: Callable[[], float] = time.time,
        stale_after_s: float = STALE_SERIES_S,
    ):
        self.store = store
        self.prom = prom
        self.pg_mask = pg_mask or PgMaskReader("")
        self.clock = clock
        self.stale_after_s = float(stale_after_s)

        self._lock = threading.RLock()
        self._gpu_temp_models: dict[str, FirstOrderResidualModel] = {}
        self._gpu_power_models: dict[str, FirstOrderResidualModel] = {}
        self._cpu_models: dict[str, FourierSeasonalModel] = {}
        self._http_models: dict[str, FourierSeasonalModel] = {}

        # Exhaustion forecasters tailored to resource floors/targets
        self._disk_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.30))
        self._mem_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.50))
        self._ctn_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.45))
        self._tsdb_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.35))
        self._credit_fc = TheilSenForecaster(TheilSenConfig(floor_value=0.0, ceiling_value=80.0))

        self._dirty_windows: list[tuple[float, float]] = []
        self._last_fit_at: float = 0.0
        self._last_score_at: float = 0.0
        self._last_fit_duration_s: float = 0.0
        self._last_score_duration_s: float = 0.0
        self._metrics_text: str = self._empty_metrics()

    def _empty_metrics(self) -> str:
        buf = MetricFamilyBuffer()
        buf.declare("moni_ml_up", "gauge", "1 when the Moni-ML scorer process is alive.")
        buf.add("moni_ml_up", 1.0)
        return buf.render()

    def fit_all(self, now: float | None = None) -> None:
        """Re-fit stateful baseline & residual models on clean history (excluding test_windows)."""
        t_start = time.monotonic()
        cur_now = float(self.clock() if now is None else now)
        dirty = self.pg_mask.fetch_dirty_windows(cur_now - self.store.retention_s)

        # 1. Host CPU seasonal models (24h Fourier + Huber)
        new_cpu: dict[str, FourierSeasonalModel] = {}
        for s in self.store.load_by_kind("host_cpu"):
            mask = build_clean_mask(s.timestamps, dirty)
            model = FourierSeasonalModel(FourierConfig())
            model.fit(s.timestamps, s.values, clean_mask=mask)
            new_cpu[s.series_key] = model

        # 2. HTTP probe latency seasonal models
        new_http: dict[str, FourierSeasonalModel] = {}
        for s in self.store.load_by_kind("http_latency"):
            mask = build_clean_mask(s.timestamps, dirty)
            model = FourierSeasonalModel(
                FourierConfig(sigma_floor=0.015, min_delta=0.08, z_threshold=4.0, for_duration_s=180.0)
            )
            model.fit(s.timestamps, s.values, clean_mask=mask)
            new_http[s.series_key] = model

        # 3. GPU thermal & power residual models conditioned on GPU_UTIL
        util_by_id = {
            (s.labels.get("host", ""), s.labels.get("gpu", "0")): s
            for s in self.store.load_by_kind("gpu_util")
        }
        new_gpu_temp: dict[str, FirstOrderResidualModel] = {}
        for s in self.store.load_by_kind("gpu_temp"):
            key = (s.labels.get("host", ""), s.labels.get("gpu", "0"))
            u_series = util_by_id.get(key)
            if u_series is None or len(u_series.timestamps) < 10:
                continue
            u_aligned = np.interp(s.timestamps, u_series.timestamps, u_series.values)
            mask = build_clean_mask(s.timestamps, dirty)
            rm = FirstOrderResidualModel(
                ResidualConfig(sigma_floor=1.5, z_threshold=4.0, min_abs_residual=6.0, for_duration_s=30.0)
            )
            rm.fit(s.timestamps, u_aligned, s.values, clean_mask=mask)
            new_gpu_temp[s.series_key] = rm

        new_gpu_power: dict[str, FirstOrderResidualModel] = {}
        for s in self.store.load_by_kind("gpu_power"):
            key = (s.labels.get("host", ""), s.labels.get("gpu", "0"))
            u_series = util_by_id.get(key)
            if u_series is None or len(u_series.timestamps) < 10:
                continue
            u_aligned = np.interp(s.timestamps, u_series.timestamps, u_series.values)
            mask = build_clean_mask(s.timestamps, dirty)
            pm = FirstOrderResidualModel(
                ResidualConfig(
                    tau_candidates_s=(0.0, 15.0, 30.0),
                    sigma_floor=6.0,
                    z_threshold=4.0,
                    min_abs_residual=25.0,
                    for_duration_s=60.0,
                )
            )
            pm.fit(s.timestamps, u_aligned, s.values, clean_mask=mask)
            new_gpu_power[s.series_key] = pm

        elapsed = time.monotonic() - t_start
        with self._lock:
            self._dirty_windows = dirty
            self._cpu_models = new_cpu
            self._http_models = new_http
            self._gpu_temp_models = new_gpu_temp
            self._gpu_power_models = new_gpu_power
            self._last_fit_at = cur_now
            self._last_fit_duration_s = elapsed

    def _is_fresh(self, s: StoredSeries, now: float) -> bool:
        return len(s.timestamps) > 0 and (now - float(s.timestamps[-1])) <= self.stale_after_s

    def score_all(self, now: float | None = None, sync_prom: bool = True) -> str:
        """Pull delta samples, evaluate all models, and build the Prometheus /metrics payload."""
        t_start = time.monotonic()
        cur_now = float(self.clock() if now is None else now)

        if sync_prom and self.prom is not None:
            self.prom.sync_incremental(self.store, cur_now)
            # Trigger initial fit immediately once cold backfill populates RingStore
            if self._last_fit_at == 0.0 and self.store.series_count() > 0:
                self.fit_all(cur_now)

        buf = MetricFamilyBuffer()
        buf.declare("moni_ml_up", "gauge", "1 when the Moni-ML scorer process is alive.")
        buf.declare("moni_ml_last_score_timestamp_seconds", "gauge", "Unix timestamp of the latest scoring round.")
        buf.declare("moni_ml_last_fit_timestamp_seconds", "gauge", "Unix timestamp of the latest clean model fit.")
        buf.declare("moni_ml_score_duration_seconds", "gauge", "Duration of the latest scoring round in seconds.")
        buf.declare("moni_ml_fit_duration_seconds", "gauge", "Duration of the latest model fit in seconds.")
        buf.declare("moni_ml_dirty_windows_active", "gauge", "Number of masked test/outage windows in 48h history.")
        buf.declare("moni_ml_series_tracked", "gauge", "Number of time series stored in the 48h ring buffer.")
        buf.declare("moni_ml_model_ready", "gauge", "1 when a model has enough clean training data, 0 during cold start.")

        # Seasonal CPU & HTTP latency families
        buf.declare("moni_ml_cpu_expected_ratio", "gauge", "Expected host CPU usage ratio (0..1) from 24h Fourier baseline.")
        buf.declare("moni_ml_cpu_upper_band_ratio", "gauge", "Upper normal CPU ratio band from 24h Fourier baseline.")
        buf.declare("moni_ml_cpu_seasonal_zscore", "gauge", "Robust MAD z-score of 5m CPU usage against 24h Fourier baseline.")
        buf.declare("moni_ml_http_latency_expected_seconds", "gauge", "Expected HTTP probe latency in seconds.")
        buf.declare("moni_ml_http_latency_zscore", "gauge", "Robust z-score of HTTP probe latency.")

        # GPU thermal & power contextual residual families
        buf.declare("moni_ml_gpu_temp_expected_celsius", "gauge", "Expected GPU temperature in Celsius given utilization inertia.")
        buf.declare("moni_ml_gpu_temp_upper_band_celsius", "gauge", "Upper normal GPU temperature band in Celsius.")
        buf.declare("moni_ml_gpu_temp_residual_celsius", "gauge", "Observed minus expected GPU temperature in Celsius.")
        buf.declare("moni_ml_gpu_temp_residual_zscore", "gauge", "Robust MAD z-score of GPU thermal residual.")
        buf.declare("moni_ml_gpu_power_residual_zscore", "gauge", "Robust MAD z-score of GPU power draw residual.")

        # Time-to-Exhaustion (Theil-Sen) families
        buf.declare("moni_ml_disk_exhaustion_eta_seconds", "gauge", "Robust Theil-Sen ETA in seconds until filesystem reaches 100% (+Inf if safe).")
        buf.declare("moni_ml_memory_exhaustion_eta_seconds", "gauge", "Robust Theil-Sen ETA in seconds until host RAM reaches 95% (+Inf if safe).")
        buf.declare("moni_ml_container_memory_exhaustion_eta_seconds", "gauge", "Robust Theil-Sen ETA in seconds until container reaches mem_limit (+Inf if safe).")
        buf.declare("moni_ml_cloud_credit_exhaustion_eta_seconds", "gauge", "Robust Theil-Sen ETA in seconds until EC2 CPU credits hit 0 (+Inf if safe).")
        buf.declare("moni_ml_tsdb_exhaustion_eta_seconds", "gauge", "Robust Theil-Sen ETA in seconds until Prometheus TSDB hits 5GB cap (+Inf if safe).")
        buf.declare("moni_ml_growth_rate_per_hour", "gauge", "Robust Theil-Sen hourly change rate of tracked capacity signals.")

        with self._lock:
            cpu_models = dict(self._cpu_models)
            http_models = dict(self._http_models)
            gpu_temp_models = dict(self._gpu_temp_models)
            gpu_power_models = dict(self._gpu_power_models)
            dirty_cnt = len(self._dirty_windows)
            last_fit = self._last_fit_at
            fit_dur = self._last_fit_duration_s

        # 1. Score Host CPU
        for s in self.store.load_by_kind("host_cpu"):
            if not self._is_fresh(s, cur_now):
                continue
            host_lbl = {"host": s.labels.get("host", "")}
            model = cpu_models.get(s.series_key)
            if model is None or not model.ready:
                buf.add("moni_ml_model_ready", 0.0, {**host_lbl, "model": "cpu_seasonal"})
                continue
            sc = model.score_latest(s.timestamps, s.values)
            buf.add("moni_ml_model_ready", 1.0 if sc.ready else 0.0, {**host_lbl, "model": "cpu_seasonal"})
            if sc.ready:
                buf.add("moni_ml_cpu_expected_ratio", sc.expected, host_lbl)
                buf.add("moni_ml_cpu_upper_band_ratio", sc.upper_band, host_lbl)
                buf.add("moni_ml_cpu_seasonal_zscore", sc.zscore, host_lbl)

        # 2. Score HTTP Latency
        for s in self.store.load_by_kind("http_latency"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {k: v for k, v in s.labels.items() if k in ("host", "service", "instance", "path")}
            model = http_models.get(s.series_key)
            if model is None or not model.ready:
                buf.add("moni_ml_model_ready", 0.0, {**lbl, "model": "http_latency"})
                continue
            sc = model.score_latest(s.timestamps, s.values)
            buf.add("moni_ml_model_ready", 1.0 if sc.ready else 0.0, {**lbl, "model": "http_latency"})
            if sc.ready:
                buf.add("moni_ml_http_latency_expected_seconds", sc.expected, lbl)
                buf.add("moni_ml_http_latency_zscore", sc.zscore, lbl)

        # 3. Score GPU Thermal & Power Residuals
        util_by_id = {
            (s.labels.get("host", ""), s.labels.get("gpu", "0")): s
            for s in self.store.load_by_kind("gpu_util")
        }
        for s in self.store.load_by_kind("gpu_temp"):
            if not self._is_fresh(s, cur_now):
                continue
            key = (s.labels.get("host", ""), s.labels.get("gpu", "0"))
            u_series = util_by_id.get(key)
            dag_lbl = _gpu_dag_labels(s.labels)
            model = gpu_temp_models.get(s.series_key)
            if model is None or not model.ready or u_series is None or not self._is_fresh(u_series, cur_now):
                buf.add("moni_ml_model_ready", 0.0, {**dag_lbl, "model": "gpu_thermal"})
                continue
            tail_n = min(len(s.timestamps), 60)
            t_tail = s.timestamps[-tail_n:]
            y_tail = s.values[-tail_n:]
            u_tail = np.interp(t_tail, u_series.timestamps, u_series.values)
            sc = model.score_latest(t_tail, u_tail, y_tail)
            buf.add("moni_ml_model_ready", 1.0 if sc.ready else 0.0, {**dag_lbl, "model": "gpu_thermal"})
            if sc.ready:
                buf.add("moni_ml_gpu_temp_expected_celsius", sc.expected, dag_lbl)
                buf.add("moni_ml_gpu_temp_upper_band_celsius", sc.upper_band, dag_lbl)
                buf.add("moni_ml_gpu_temp_residual_celsius", sc.residual, dag_lbl)
                buf.add("moni_ml_gpu_temp_residual_zscore", sc.zscore, dag_lbl)

        for s in self.store.load_by_kind("gpu_power"):
            if not self._is_fresh(s, cur_now):
                continue
            key = (s.labels.get("host", ""), s.labels.get("gpu", "0"))
            u_series = util_by_id.get(key)
            dag_lbl = _gpu_dag_labels(s.labels)
            model = gpu_power_models.get(s.series_key)
            if model is None or not model.ready or u_series is None or not self._is_fresh(u_series, cur_now):
                continue
            tail_n = min(len(s.timestamps), 30)
            t_tail = s.timestamps[-tail_n:]
            y_tail = s.values[-tail_n:]
            u_tail = np.interp(t_tail, u_series.timestamps, u_series.values)
            sc = model.score_latest(t_tail, u_tail, y_tail)
            if sc.ready:
                buf.add("moni_ml_gpu_power_residual_zscore", sc.zscore, dag_lbl)

        # 4. Score Time-to-Exhaustion Forecasts (Theil-Sen)
        for s in self.store.load_by_kind("disk_usage"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {k: v for k, v in s.labels.items() if k in ("host", "mountpoint", "device", "fstype")}
            fc = self._disk_fc.predict_at(s.timestamps, s.values, target=1.0)
            buf.add("moni_ml_model_ready", 1.0 if fc.ready else 0.0, {**lbl, "model": "disk_exhaustion"})
            if fc.ready:
                buf.add("moni_ml_disk_exhaustion_eta_seconds", fc.eta_seconds, lbl)
                buf.add("moni_ml_growth_rate_per_hour", fc.slope_per_sec * 3600.0, {**lbl, "resource": "disk"})

        for s in self.store.load_by_kind("host_mem"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {"host": s.labels.get("host", "")}
            fc = self._mem_fc.predict_at(s.timestamps, s.values, target=0.95)
            buf.add("moni_ml_model_ready", 1.0 if fc.ready else 0.0, {**lbl, "model": "memory_exhaustion"})
            if fc.ready:
                buf.add("moni_ml_memory_exhaustion_eta_seconds", fc.eta_seconds, lbl)
                buf.add("moni_ml_growth_rate_per_hour", fc.slope_per_sec * 3600.0, {**lbl, "resource": "host_memory"})

        for s in self.store.load_by_kind("container_mem"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {
                k: v
                for k, v in s.labels.items()
                if k in (
                    "host",
                    "container_label_com_docker_compose_project",
                    "container_label_com_docker_compose_service",
                    "name",
                )
            }
            fc = self._ctn_fc.predict_at(s.timestamps, s.values, target=1.0)
            buf.add("moni_ml_model_ready", 1.0 if fc.ready else 0.0, {**lbl, "model": "container_memory_exhaustion"})
            if fc.ready:
                buf.add("moni_ml_container_memory_exhaustion_eta_seconds", fc.eta_seconds, lbl)
                buf.add("moni_ml_growth_rate_per_hour", fc.slope_per_sec * 3600.0, {**lbl, "resource": "container_memory"})

        for s in self.store.load_by_kind("ec2_credits"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {
                "host": s.labels.get("host", "cloud-workload"),
                "node": "cloud-workload",
                "path": s.labels.get("path", "public_api"),
            }
            if s.labels.get("dimension_InstanceId"):
                lbl["dimension_InstanceId"] = s.labels["dimension_InstanceId"]
            fc = self._credit_fc.predict_at(s.timestamps, s.values, target=0.0)
            buf.add("moni_ml_model_ready", 1.0 if fc.ready else 0.0, {**lbl, "model": "cloud_credit_exhaustion"})
            if fc.ready:
                buf.add("moni_ml_cloud_credit_exhaustion_eta_seconds", fc.eta_seconds, lbl)
                buf.add("moni_ml_growth_rate_per_hour", fc.slope_per_sec * 3600.0, {**lbl, "resource": "cloud_credits"})

        for s in self.store.load_by_kind("tsdb_ratio"):
            if not self._is_fresh(s, cur_now):
                continue
            lbl = {"host": s.labels.get("host", "monitoring-vm1")}
            fc = self._tsdb_fc.predict_at(s.timestamps, s.values, target=1.0)
            buf.add("moni_ml_model_ready", 1.0 if fc.ready else 0.0, {**lbl, "model": "tsdb_exhaustion"})
            if fc.ready:
                buf.add("moni_ml_tsdb_exhaustion_eta_seconds", fc.eta_seconds, lbl)
                buf.add("moni_ml_growth_rate_per_hour", fc.slope_per_sec * 3600.0, {**lbl, "resource": "tsdb"})

        score_dur = time.monotonic() - t_start
        buf.add("moni_ml_up", 1.0)
        buf.add("moni_ml_last_score_timestamp_seconds", cur_now)
        buf.add("moni_ml_last_fit_timestamp_seconds", last_fit)
        buf.add("moni_ml_score_duration_seconds", score_dur)
        buf.add("moni_ml_fit_duration_seconds", fit_dur)
        buf.add("moni_ml_dirty_windows_active", float(dirty_cnt))
        buf.add("moni_ml_series_tracked", float(self.store.series_count()))

        rendered = buf.render()
        with self._lock:
            self._last_score_at = cur_now
            self._last_score_duration_s = score_dur
            self._metrics_text = rendered
        return rendered

    def metrics_snapshot(self) -> str:
        with self._lock:
            return self._metrics_text

    def health_snapshot(self) -> dict:
        with self._lock:
            return {
                "status": "ok",
                "series_tracked": self.store.series_count(),
                "last_score_at": self._last_score_at,
                "last_fit_at": self._last_fit_at,
                "dirty_windows": len(self._dirty_windows),
            }

    def start_background(self, score_interval_s: float = 30.0, fit_interval_s: float = 900.0) -> threading.Event:
        stop = threading.Event()

        def loop() -> None:
            next_fit = 0.0
            while not stop.is_set():
                t0 = time.monotonic()
                try:
                    self.score_all(sync_prom=True)
                    if time.monotonic() >= next_fit:
                        self.fit_all()
                        # Refresh snapshot right after refitting so new model_ready states appear promptly
                        self.score_all(sync_prom=False)
                        next_fit = time.monotonic() + fit_interval_s
                except Exception:
                    log.exception("lỗi vòng chấm điểm/huấn luyện của moni-ml")
                wait_s = max(1.0, score_interval_s - (time.monotonic() - t0))
                stop.wait(wait_s)

        threading.Thread(target=loop, name="moni-ml-worker", daemon=True).start()
        return stop


def make_http_handler(service: MlService):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, code: int, body: bytes, content_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path == "/health":
                payload = json.dumps(service.health_snapshot()).encode("utf-8")
                self._send(200, payload, "application/json; charset=utf-8")
            elif self.path == "/metrics":
                payload = service.metrics_snapshot().encode("utf-8")
                self._send(200, payload, "text/plain; version=0.0.4; charset=utf-8")
            else:
                self._send(404, b"not found\n", "text/plain; charset=utf-8")

    return Handler


def main() -> int:
    port = int(os.environ.get("MONI_ML_PORT", "8082"))
    store_path = os.environ.get("MONI_ML_STORE", "/data/series.sqlite")
    retention_h = float(os.environ.get("MONI_ML_RETENTION_HOURS", "48"))
    prom_url = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")
    pg_dsn = os.environ.get("MONI_ML_PG_DSN", "")
    score_every = float(os.environ.get("MONI_ML_SCORE_INTERVAL", "30"))
    fit_every = float(os.environ.get("MONI_ML_FIT_INTERVAL", "900"))

    store = RingStore(store_path, retention_s=retention_h * 3600.0 if retention_h > 0 else DEFAULT_RETENTION_S)
    prom = PromClient(prom_url, max_backfill_s=store.retention_s) if prom_url else None
    pg_mask = PgMaskReader(pg_dsn)
    svc = MlService(store=store, prom=prom, pg_mask=pg_mask)
    svc.start_background(score_interval_s=score_every, fit_interval_s=fit_every)

    log.info("moni-ml lắng nghe tại :%d (store=%s, retention=%.0fh)", port, store_path, retention_h)
    ThreadingHTTPServer(("0.0.0.0", port), make_http_handler(svc)).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
