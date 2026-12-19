"""Moni-ML HTTP scorer (:8082): single pure Multi-Modal Isolation Forest (Prometheus + Loki).

Focused responsibilities:
1. **Score loop (every 30s)**: pulls 60s-aligned delta samples from Prometheus and Loki LogQL
   into ``/data/series.sqlite`` (with automatic backfill for late-joining hosts and 3m startup
   warm-up suppression), evaluates each service's fitted ``MultimodalIsolationForest``, and
   publishes ``moni_ml_*`` metrics on ``:8082/metrics``.
2. **Clean-fit & Service-Addition Adaptation loop (every 15m)**:
   - Reads ``test_window_ranges`` and ``incidents`` from PostgreSQL (read-only ``grafana_ro``)
     to mask out ``demo.sh`` fault injections and outages from training data.
   - Detects newly deployed services or ``dag_snapshots`` topology changes and resets host
     training cutoffs so capacity additions are re-learned instead of causing false alarms.
"""

from __future__ import annotations

from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
import re
import sqlite3
import threading
import time
from typing import Callable, Mapping
import numpy as np

from collectors.loki_client import EXCLUDED_LOG_SERVICES, LokiClient
from collectors.pg_mask import PgMaskReader, build_clean_mask
from collectors.prom_client import PromClient
from models.multimodal_iforest import MultimodalConfig, MultimodalIsolationForest
from storage.ring_store import DEFAULT_RETENTION_S, RingStore, StoredSeries

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("moni_ml")

STALE_SERIES_S = 180.0           # suppress scoring if a service stream has had no samples for > 3m
MULTIMODAL_WARMUP_S = 180.0      # 3m startup banner warm-up grace for newly started containers
BASELINE_SETTLE_GRACE_S = 600.0  # 10m settle grace after topology change / new service deploy
NEW_SERVICE_LEAD_S = 1800.0      # service starting >= 30m after host's earliest history = newly added

_VALID_METRIC_RE = re.compile(r"^moni_ml_[a-z0-9_]+$")
_VALID_LABEL_KEY_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_FORBIDDEN_LABELS = frozenset({"job", "instance"})


def _esc_label(val: str) -> str:
    return str(val).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _sanitize_labels(labels: Mapping[str, str] | None) -> dict[str, str]:
    if not labels:
        return {}
    clean: dict[str, str] = {}
    for k, v in labels.items():
        ks = str(k)
        if ks in _FORBIDDEN_LABELS or ks.startswith("__") or not _VALID_LABEL_KEY_RE.match(ks):
            continue
        clean[ks] = str(v)
    return clean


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
    if abs(val) >= 1e9:
        return f"{val:.3f}"
    return f"{val:.6g}"


class MetricFamilyBuffer:
    """Builds strictly validated Prometheus text exposition format (0.0.4) restricted to moni_ml_*."""

    def __init__(self) -> None:
        self._meta: dict[str, tuple[str, str]] = {}
        self._samples: dict[str, list[tuple[dict[str, str], str]]] = {}

    def declare(self, name: str, mtype: str, help_text: str) -> None:
        if not _VALID_METRIC_RE.match(name):
            raise ValueError(f"Metric name {name!r} violates moni_ml_* namespace policy")
        self._meta.setdefault(name, (mtype, help_text))
        self._samples.setdefault(name, [])

    def add(self, name: str, value: float, labels: Mapping[str, str] | None = None) -> None:
        if not _VALID_METRIC_RE.match(name):
            raise ValueError(f"Metric name {name!r} violates moni_ml_* namespace policy")
        rendered = _fmt_prom_float(float(value))
        if rendered is None:
            return
        self._samples.setdefault(name, []).append((_sanitize_labels(labels), rendered))

    def render(self) -> str:
        lines: list[str] = []
        for name, (mtype, help_text) in self._meta.items():
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {mtype}")
            for lbls, val_str in self._samples.get(name, []):
                lines.append(f"{name}{_fmt_labels(lbls)} {val_str}")
        return "\n".join(lines) + "\n"


def _multimodal_dag_labels(host: str, log_service: str) -> dict[str, str]:
    """Build DAG-safe labels for Isolation Forest models across VM1, VM2, and EC2.

    Exposes ``host`` and ``log_service`` (matching Dashboard 07 ``moni-logs``), and attaches
    ``service`` strictly when ``(host, log_service)`` maps to a service/exporter node in
    ``dag.json`` (``workload-db``, ``node-exporter``, ``cadvisor`` on VM2; ``cloud-ingress``
    via ``caddy`` on EC2) so ``Engine.node_of()`` attaches E3 precursors without unmapped warnings.
    """
    lbl: dict[str, str] = {"host": host, "log_service": log_service}
    if host == "workload-vm2" and log_service in ("postgres", "postgres-exporter", "node-exporter", "cadvisor"):
        lbl["service"] = log_service
    elif host == "cloud-workload" and log_service in ("caddy", "cloud-ingress"):
        lbl["service"] = "caddy"
    return lbl


class MlService:
    """Single-model Multi-Modal Isolation Forest pipeline."""

    def __init__(
        self,
        store: RingStore,
        prom: PromClient | None = None,
        loki: LokiClient | None = None,
        pg_mask: PgMaskReader | None = None,
        clock: Callable[[], float] = time.time,
        stale_after_s: float = STALE_SERIES_S,
        multimodal_warmup_s: float = MULTIMODAL_WARMUP_S,
    ):
        self.store = store
        self.prom = prom
        self.loki = loki
        self.pg_mask = pg_mask or PgMaskReader("")
        self.clock = clock
        self.stale_after_s = float(stale_after_s)
        self.multimodal_warmup_s = float(multimodal_warmup_s)

        self._lock = threading.RLock()
        self._mm_models: dict[tuple[str, str], MultimodalIsolationForest] = {}
        self._host_reset_at: dict[str, float] = {}
        self._dirty_windows: list[tuple[float, float]] = []
        self._topology_changed_at: float = 0.0
        self._last_fit_at: float = 0.0
        self._mask_ok: bool = True
        self._last_score_at: float = 0.0
        self._last_fit_duration_s: float = 0.0
        self._last_score_duration_s: float = 0.0
        self._metrics_text: str = self._empty_metrics()

    def _empty_metrics(self) -> str:
        buf = MetricFamilyBuffer()
        buf.declare("moni_ml_up", "gauge", "1 when the Moni-ML scorer process is alive.")
        buf.add("moni_ml_up", 1.0)
        return buf.render()

    def _compute_host_baseline_resets(self, topo_changed_at: float) -> dict[str, float]:
        """Detect newly added services or topology updates per host so baselines reset cleanly."""
        resets: dict[str, float] = {}
        host_earliest: dict[str, float] = {}
        for s in self.store.load_by_kind("host_cpu"):
            h = s.labels.get("host", "")
            if h:
                host_earliest[h] = min(host_earliest.get(h, s.first_seen_ts), s.first_seen_ts)

        if topo_changed_at > 0.0:
            for h, h_first in host_earliest.items():
                if topo_changed_at > h_first + 60.0:
                    resets[h] = max(resets.get(h, 0.0), topo_changed_at + BASELINE_SETTLE_GRACE_S)

        for kind in ("container_mem", "http_latency", "log_total"):
            for s in self.store.load_by_kind(kind):
                if not s.backfilled:
                    continue
                h = s.labels.get("host", "")
                h_first = host_earliest.get(h)
                if h and h_first is not None and s.first_seen_ts >= h_first + NEW_SERVICE_LEAD_S:
                    resets[h] = max(resets.get(h, 0.0), s.first_seen_ts + BASELINE_SETTLE_GRACE_S)

        return resets

    def _build_metric_lookup_maps(self) -> tuple[
        dict[tuple[str, str], StoredSeries],
        dict[str, StoredSeries],
        dict[str, StoredSeries],
        dict[tuple[str, str], StoredSeries],
        dict[tuple[str, str], StoredSeries],
    ]:
        tot_by_pair = {
            (s.labels.get("host", ""), s.labels.get("log_service", "")): s
            for s in self.store.load_by_kind("log_total")
        }
        cpu_by_host = {s.labels.get("host", ""): s for s in self.store.load_by_kind("host_cpu")}
        mem_by_host = {s.labels.get("host", ""): s for s in self.store.load_by_kind("host_mem")}
        ctn_by_pair = {
            (s.labels.get("host", ""), s.labels.get("container_label_com_docker_compose_service", "")): s
            for s in self.store.load_by_kind("container_mem")
        }
        http_by_pair: dict[tuple[str, str], StoredSeries] = {}
        for s in self.store.load_by_kind("http_latency"):
            h = s.labels.get("host", "")
            svc = s.labels.get("service", "")
            if h and svc:
                http_by_pair[(h, svc)] = s
                if svc == "cloud-ingress":
                    http_by_pair[(h, "caddy")] = s
        return tot_by_pair, cpu_by_host, mem_by_host, ctn_by_pair, http_by_pair

    @staticmethod
    def _align_series(target_ts: np.ndarray, src: StoredSeries | None) -> np.ndarray:
        if src is None or len(src.timestamps) == 0:
            return np.zeros(len(target_ts), dtype=np.float64)
        return np.interp(target_ts, src.timestamps, src.values)

    def fit_all(self, now: float | None = None) -> None:
        """Fit per-service pure Isolation Forest models on clean post-change history."""
        t_start = time.monotonic()
        cur_now = float(self.clock() if now is None else now)
        ctx = self.pg_mask.fetch_context(cur_now - self.store.retention_s)
        if not getattr(self.pg_mask, "last_ok", True):
            # Fail-closed (lab 19/12 17:31-19:19): grafana_ro hit its connection limit, the mask
            # came back empty and every 15-min refit learned the db-degrade trials as "normal"
            # (iforest_z peaked at 3.0-3.7 < 4.0 -> 0/5 detected). Keep the previous models.
            with self._lock:
                self._mask_ok = False
            log.warning("bỏ qua lần học lại: không đọc được cửa sổ thử nghiệm từ PostgreSQL, giữ mô hình cũ")
            return
        dirty = ctx.dirty_windows
        host_resets = self._compute_host_baseline_resets(ctx.topology_changed_at)

        tot_by_pair, cpu_by_host, mem_by_host, ctn_by_pair, http_by_pair = self._build_metric_lookup_maps()
        new_mm: dict[tuple[str, str], MultimodalIsolationForest] = {}
        for err_s in self.store.load_by_kind("log_error"):
            h = err_s.labels.get("host", "")
            svc = err_s.labels.get("log_service", "")
            if not h or svc in EXCLUDED_LOG_SERVICES:
                continue
            ts = err_s.timestamps
            tot_vals = self._align_series(ts, tot_by_pair.get((h, svc)))
            cpu_vals = self._align_series(ts, cpu_by_host.get(h))
            aux_src = ctn_by_pair.get((h, svc)) or http_by_pair.get((h, svc)) or mem_by_host.get(h)
            aux_vals = self._align_series(ts, aux_src)

            mask = build_clean_mask(ts, dirty)
            reset_cutoff = host_resets.get(h, 0.0)
            min_ts = max(err_s.first_seen_ts, reset_cutoff) if reset_cutoff > 0.0 else err_s.first_seen_ts

            mm_model = MultimodalIsolationForest(MultimodalConfig())
            mm_model.fit(
                ts,
                err_s.values,
                tot_vals,
                cpu_vals,
                aux_vals,
                clean_mask=mask,
                min_timestamp=min_ts,
            )
            new_mm[(h, svc)] = mm_model

        elapsed = time.monotonic() - t_start
        with self._lock:
            self._dirty_windows = dirty
            self._topology_changed_at = ctx.topology_changed_at
            self._host_reset_at = host_resets
            self._mm_models = new_mm
            self._mask_ok = True
            self._last_fit_at = cur_now
            self._last_fit_duration_s = elapsed

    def _is_fresh(self, s: StoredSeries, now: float) -> bool:
        return len(s.timestamps) > 0 and (now - float(s.timestamps[-1])) <= self.stale_after_s

    def score_all(self, now: float | None = None, sync_prom: bool = True) -> str:
        """Pull delta samples, score every service's Isolation Forest, and render /metrics."""
        t_start = time.monotonic()
        cur_now = float(self.clock() if now is None else now)

        if sync_prom:
            if self.prom is not None:
                self.prom.sync_incremental(self.store, cur_now)
            if self.loki is not None:
                self.loki.sync_incremental(self.store, cur_now)
            if self._last_fit_at == 0.0 and self.store.series_count() > 0:
                self.fit_all(cur_now)

        buf = MetricFamilyBuffer()
        buf.declare("moni_ml_up", "gauge", "1 when the Moni-ML scorer process is alive.")
        buf.declare("moni_ml_last_score_timestamp_seconds", "gauge", "Unix timestamp of the latest scoring round.")
        buf.declare("moni_ml_last_fit_timestamp_seconds", "gauge", "Unix timestamp of the latest clean Isolation Forest fit.")
        buf.declare("moni_ml_score_duration_seconds", "gauge", "Duration of the latest scoring round in seconds.")
        buf.declare("moni_ml_fit_duration_seconds", "gauge", "Duration of the latest Isolation Forest fit in seconds.")
        buf.declare("moni_ml_dirty_windows_active", "gauge", "Number of masked test/outage windows in 48h history.")
        buf.declare("moni_ml_training_mask_ok", "gauge", "1 when the last refit could read test/outage windows from PostgreSQL; 0 = refit skipped (fail-closed).")
        buf.declare("moni_ml_series_tracked", "gauge", "Number of time series stored in the 48h ring buffer.")
        buf.declare("moni_ml_host_baseline_reset_timestamp_seconds", "gauge", "Epoch timestamp after which host baseline was reset due to service/topology addition.")
        buf.declare("moni_ml_model_ready", "gauge", "1 when a service Isolation Forest has >= 45m of clean post-change training data.")

        # Pure Standard Multi-Modal Isolation Forest metrics
        buf.declare("moni_ml_iforest_score", "gauge", "Pure Liu-Ting-Zhou Isolation Forest score in (0, 1] (-score_samples).")
        buf.declare("moni_ml_iforest_zscore", "gauge", "Standardized Isolation Forest excess score above clean service baseline.")
        buf.declare("moni_ml_log_feature_zscore", "gauge", "Explainability: standardized log-modality displacement (error rate, ratio, volume).")
        buf.declare("moni_ml_metric_feature_zscore", "gauge", "Explainability: standardized metric-modality displacement (CPU, memory or HTTP latency).")
        buf.declare("moni_ml_log_error_rate_per_minute", "gauge", "Smoothed 2m Loki error/fatal/5xx/auth-failure lines per minute.")
        buf.declare("moni_ml_log_total_rate_per_minute", "gauge", "Smoothed 2m Loki total log lines per minute.")

        with self._lock:
            mm_models = dict(self._mm_models)
            host_resets = dict(self._host_reset_at)
            dirty_cnt = len(self._dirty_windows)
            last_fit = self._last_fit_at
            fit_dur = self._last_fit_duration_s

        for h, r_ts in sorted(host_resets.items()):
            buf.add("moni_ml_host_baseline_reset_timestamp_seconds", r_ts, {"host": h})

        ctn_start_by_svc = {
            (
                s.labels.get("host", ""),
                s.labels.get("container_label_com_docker_compose_service", ""),
            ): float(s.values[-1])
            for s in self.store.load_by_kind("container_start")
            if len(s.values) > 0
        }
        tot_by_pair, cpu_by_host, mem_by_host, ctn_by_pair, http_by_pair = self._build_metric_lookup_maps()

        for err_s in self.store.load_by_kind("log_error"):
            if not self._is_fresh(err_s, cur_now):
                continue
            h = err_s.labels.get("host", "")
            svc = err_s.labels.get("log_service", "")
            if not h or svc in EXCLUDED_LOG_SERVICES:
                continue
            dag_lbl = _multimodal_dag_labels(h, svc)
            started_at = ctn_start_by_svc.get((h, svc), err_s.first_seen_ts)
            reset_ts = host_resets.get(h, 0.0)
            if (cur_now - started_at < self.multimodal_warmup_s) or (reset_ts > 0.0 and cur_now < reset_ts):
                buf.add("moni_ml_model_ready", 0.0, {**dag_lbl, "model": "multimodal_iforest"})
                continue

            mm_model = mm_models.get((h, svc))
            if mm_model is None or not mm_model.ready:
                buf.add("moni_ml_model_ready", 0.0, {**dag_lbl, "model": "multimodal_iforest"})
                continue

            tail_n = min(len(err_s.timestamps), 15)
            t_tail = err_s.timestamps[-tail_n:]
            e_tail = err_s.values[-tail_n:]
            tot_tail = self._align_series(t_tail, tot_by_pair.get((h, svc)))
            cpu_tail = self._align_series(t_tail, cpu_by_host.get(h))
            aux_src = ctn_by_pair.get((h, svc)) or http_by_pair.get((h, svc)) or mem_by_host.get(h)
            aux_tail = self._align_series(t_tail, aux_src)

            sc = mm_model.score_latest(t_tail, e_tail, tot_tail, cpu_tail, aux_tail)
            buf.add("moni_ml_model_ready", 1.0 if sc.ready else 0.0, {**dag_lbl, "model": "multimodal_iforest"})
            if sc.ready:
                buf.add("moni_ml_iforest_score", sc.iforest_score, dag_lbl)
                buf.add("moni_ml_iforest_zscore", sc.iforest_zscore, dag_lbl)
                buf.add("moni_ml_log_feature_zscore", sc.log_feature_zscore, dag_lbl)
                buf.add("moni_ml_metric_feature_zscore", sc.metric_feature_zscore, dag_lbl)
                buf.add("moni_ml_log_error_rate_per_minute", sc.err_lines_per_min, dag_lbl)
                buf.add("moni_ml_log_total_rate_per_minute", sc.total_lines_per_min, dag_lbl)

        score_dur = time.monotonic() - t_start
        buf.add("moni_ml_up", 1.0)
        buf.add("moni_ml_last_score_timestamp_seconds", cur_now)
        buf.add("moni_ml_last_fit_timestamp_seconds", last_fit)
        buf.add("moni_ml_score_duration_seconds", score_dur)
        buf.add("moni_ml_fit_duration_seconds", fit_dur)
        buf.add("moni_ml_dirty_windows_active", float(dirty_cnt))
        buf.add("moni_ml_training_mask_ok", 1.0 if self._mask_ok else 0.0)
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

    def health_snapshot(self) -> tuple[int, dict]:
        try:
            self.store.check_health()
        except sqlite3.Error:
            return 503, {"status": "error", "store": "sqlite_unavailable"}
        with self._lock:
            return 200, {
                "status": "ok",
                "store": "ok",
                "series_tracked": self.store.series_count(),
                "last_score_at": self._last_score_at,
                "last_fit_at": self._last_fit_at,
                "dirty_windows": len(self._dirty_windows),
                "host_resets": len(self._host_reset_at),
                "multimodal_models": len(self._mm_models),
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
        timeout = 5.0

        def log_message(self, *args):
            pass

        def _send(self, code: int, body: bytes, content_type: str) -> None:
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if len(self.path) > 256:
                self._send(414, b"uri too long\n", "text/plain; charset=utf-8")
                return
            if self.path == "/health":
                code, snap = service.health_snapshot()
                self._send(code, json.dumps(snap).encode("utf-8"), "application/json; charset=utf-8")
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
    loki_url = os.environ.get("LOKI_URL", "http://loki:3100")
    score_every = float(os.environ.get("MONI_ML_SCORE_INTERVAL", "30"))
    fit_every = float(os.environ.get("MONI_ML_FIT_INTERVAL", "900"))

    store = RingStore(store_path, retention_s=retention_h * 3600.0 if retention_h > 0 else DEFAULT_RETENTION_S)
    prom = PromClient(prom_url, max_backfill_s=store.retention_s) if prom_url else None
    loki_backfill_h = float(os.environ.get("MONI_ML_LOKI_BACKFILL_HOURS", "6"))
    loki = LokiClient(loki_url, max_backfill_s=min(store.retention_s, loki_backfill_h * 3600.0)) if loki_url else None
    pg_mask = PgMaskReader.from_env()
    svc = MlService(store=store, prom=prom, loki=loki, pg_mask=pg_mask)
    svc.start_background(score_interval_s=score_every, fit_interval_s=fit_every)

    log.info("moni-ml lắng nghe tại :%d (store=%s, retention=%.0fh, loki=%s)", port, store_path, retention_h, bool(loki))
    ThreadingHTTPServer(("0.0.0.0", port), make_http_handler(svc)).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
