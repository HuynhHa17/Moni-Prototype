"""Incremental Prometheus HTTP collector for Moni-ML (stdlib urllib only).

Fixes over naive incremental pulling:
1. **Strict 60s grid alignment**: ``RingStore`` only receives 60s-aligned range samples so
   sample density is uniform across the entire 48h buffer (no 30s/60s mixed density).
2. **Per-series backfill recovery**: if a host (e.g. EC2 or VM2) was unreachable when ``moni-ml``
   booted, or a new service appears later, any series with ``backfilled == False`` triggers a
   one-time 48h backfill and is then marked ``backfilled = True``.
3. **Ghost-container filtering & stable Compose identity**: ``container_mem`` filters by
   ``container_last_seen > time() - 60`` and aggregates by ``(host, compose_project, compose_service)``
   (excluding volatile container ``name``), plus tracks ``container_start`` to suppress startup
   warm-up false alarms during the first 15 minutes of container uptime.
4. **Anti-aliased GPU 1m averages**: uses ``avg_over_time(...[1m])`` across 15s scrapes.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import math
import urllib.parse
import urllib.request
from typing import Mapping, Sequence

from storage.ring_store import DEFAULT_RETENTION_S, RingStore

log = logging.getLogger("moni_ml.prom")


@dataclass(frozen=True)
class QuerySpec:
    kind: str
    expr: str
    keep_labels: tuple[str, ...]
    backfill: bool = True
    live_expr: str = ""  # optional low-latency instant expression for current minute bucket


STEP1_QUERIES: tuple[QuerySpec, ...] = (
    QuerySpec(
        kind="host_cpu",
        expr="avg_over_time(node:cpu_usage_ratio:rate2m[1m])",
        live_expr="node:cpu_usage_ratio:rate2m",
        keep_labels=("host", "environment"),
    ),
    QuerySpec(
        kind="host_mem",
        expr="avg_over_time(node:memory_usage_ratio[1m])",
        live_expr="node:memory_usage_ratio",
        keep_labels=("host", "environment"),
    ),
    QuerySpec(
        kind="disk_usage",
        expr="node:filesystem_usage_ratio",
        keep_labels=("host", "mountpoint", "device", "fstype"),
    ),
    QuerySpec(
        kind="container_mem",
        expr=(
            'max by (host, container_label_com_docker_compose_project, container_label_com_docker_compose_service) ('
            '('
            'container_memory_working_set_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} '
            '/ ((container_spec_memory_limit_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} > 0) '
            'and (container_spec_memory_limit_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} < 1e18))'
            ') and on(host, name) (max by(host, name) (container_last_seen{job="cadvisor", name!=""} > time() - 60))'
            ')'
        ),
        keep_labels=(
            "host",
            "container_label_com_docker_compose_project",
            "container_label_com_docker_compose_service",
        ),
    ),
    QuerySpec(
        kind="container_start",
        expr=(
            'max by (host, container_label_com_docker_compose_project, container_label_com_docker_compose_service) ('
            'container_start_time_seconds{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} '
            'and on(host, name) (max by(host, name) (container_last_seen{job="cadvisor", name!=""} > time() - 60))'
            ')'
        ),
        keep_labels=(
            "host",
            "container_label_com_docker_compose_project",
            "container_label_com_docker_compose_service",
        ),
        backfill=False,
    ),
    QuerySpec(
        kind="gpu_temp",
        expr='avg_over_time(DCGM_FI_DEV_GPU_TEMP{job="gpu"}[1m])',
        live_expr='DCGM_FI_DEV_GPU_TEMP{job="gpu"}',
        keep_labels=("host", "gpu", "service"),
    ),
    QuerySpec(
        kind="gpu_util",
        expr='avg_over_time(DCGM_FI_DEV_GPU_UTIL{job="gpu"}[1m])',
        live_expr='DCGM_FI_DEV_GPU_UTIL{job="gpu"}',
        keep_labels=("host", "gpu", "service"),
    ),
    QuerySpec(
        kind="gpu_power",
        expr='avg_over_time(DCGM_FI_DEV_POWER_USAGE{job="gpu"}[1m])',
        live_expr='DCGM_FI_DEV_POWER_USAGE{job="gpu"}',
        keep_labels=("host", "gpu", "service"),
    ),
    QuerySpec(
        kind="http_latency",
        expr='probe_duration_seconds{job="http"} and on(job, instance, host) (probe_success{job="http"} == 1)',
        keep_labels=("host", "service", "instance", "path"),
    ),
    QuerySpec(
        kind="ec2_credits",
        expr='aws_ec2_cpucredit_balance_minimum{job="cloud-api"}',
        keep_labels=("host", "dimension_InstanceId", "path"),
    ),
    QuerySpec(
        kind="tsdb_ratio",
        expr='(prometheus_tsdb_storage_blocks_bytes{job="prometheus"} + prometheus_tsdb_wal_storage_size_bytes{job="prometheus"}) / (5 * 1024 * 1024 * 1024)',
        keep_labels=("host",),
    ),
)


def _filter_labels(raw: Mapping[str, str], keep: Sequence[str]) -> dict[str, str]:
    out = {k: str(raw[k]) for k in keep if k in raw and str(raw[k]) != ""}
    if "gpu" in out and not out.get("service"):
        out["service"] = "gpu-sim" if out["gpu"] == "0" else f"gpu-{out['gpu']}"
    return out


class PromClient:
    """HTTP client for strict 60-second grid incremental pulls with per-series backfill."""

    def __init__(
        self,
        base_url: str,
        step_s: int = 60,
        max_backfill_s: float = DEFAULT_RETENTION_S,
        chunk_s: float = 12.0 * 3600.0,
        timeout_s: float = 10.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.step_s = int(step_s)
        self.max_backfill_s = float(max_backfill_s)
        self.chunk_s = float(chunk_s)
        self.timeout_s = float(timeout_s)

    def _get_json(self, path: str, params: Mapping[str, str]) -> dict:
        qs = urllib.parse.urlencode(params)
        url = f"{self.base_url}{path}?{qs}"
        with urllib.request.urlopen(url, timeout=self.timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def query_instant(self, expr: str, now: float | None = None) -> list[tuple[dict[str, str], float, float]]:
        params: dict[str, str] = {"query": expr}
        if now is not None:
            params["time"] = f"{now:.3f}"
        payload = self._get_json("/api/v1/query", params)
        out: list[tuple[dict[str, str], float, float]] = []
        for item in payload.get("data", {}).get("result", []):
            val = item.get("value")
            if not val or len(val) < 2:
                continue
            t, v = float(val[0]), float(val[1])
            if math.isfinite(t) and math.isfinite(v):
                out.append((item.get("metric", {}), t, v))
        return out

    def query_range(self, expr: str, start_s: float, end_s: float) -> list[tuple[dict[str, str], list[float], list[float]]]:
        payload = self._get_json(
            "/api/v1/query_range",
            {
                "query": expr,
                "start": f"{start_s:.0f}",
                "end": f"{end_s:.0f}",
                "step": f"{self.step_s}s",
            },
        )
        out: list[tuple[dict[str, str], list[float], list[float]]] = []
        for item in payload.get("data", {}).get("result", []):
            ts_list: list[float] = []
            val_list: list[float] = []
            for pair in item.get("values", []):
                t, v = float(pair[0]), float(pair[1])
                if math.isfinite(t) and math.isfinite(v):
                    ts_list.append(t)
                    val_list.append(v)
            if ts_list:
                out.append((item.get("metric", {}), ts_list, val_list))
        return out

    def _pull_chunks(
        self,
        store: RingStore,
        q: QuerySpec,
        start_s: float,
        end_s: float,
        now: float,
        mark_backfilled: bool,
    ) -> tuple[int, float | None]:
        appended = 0
        latest_seen: float | None = None
        cursor = start_s
        while cursor <= end_s:
            chunk_end = min(end_s, cursor + self.chunk_s)
            try:
                results = self.query_range(q.expr, cursor, chunk_end)
            except Exception as exc:
                log.warning("query_range lỗi cho %s [%.0f..%.0f]: %s", q.kind, cursor, chunk_end, type(exc).__name__)
                break

            for raw_m, ts_list, val_list in results:
                labels = _filter_labels(raw_m, q.keep_labels)
                if not labels:
                    continue
                store.append(
                    q.kind,
                    labels,
                    ts_list,
                    val_list,
                    now=now,
                    align_step_s=float(self.step_s),
                    backfilled=mark_backfilled,
                )
                appended += len(ts_list)
                if latest_seen is None or ts_list[-1] > latest_seen:
                    latest_seen = ts_list[-1]

            if chunk_end >= end_s:
                break
            cursor = chunk_end + self.step_s
        return appended, latest_seen

    def sync_incremental(
        self,
        store: RingStore,
        now: float,
        queries: Sequence[QuerySpec] = STEP1_QUERIES,
    ) -> int:
        """Pull 60s-aligned completed history + live instant head sample without sawtooth lag."""
        if not self.base_url:
            return 0

        grid_now = math.floor(float(now) / self.step_s) * self.step_s
        last_completed = grid_now - self.step_s
        earliest_allowed = math.ceil((grid_now - self.max_backfill_s) / self.step_s) * self.step_s
        appended_total = 0

        for q in queries:
            instant_expr = q.live_expr or q.expr
            if not q.backfill:
                try:
                    for raw_m, _, v in self.query_instant(instant_expr, now=now):
                        labels = _filter_labels(raw_m, q.keep_labels)
                        if labels:
                            store.append(q.kind, labels, [grid_now], [v], now=now, align_step_s=float(self.step_s), backfilled=True)
                            appended_total += 1
                except Exception as exc:
                    log.warning("instant query lỗi cho %s: %s", q.kind, type(exc).__name__)
                continue

            wm = store.query_watermark(q.kind)
            if wm is None:
                # Cold boot: backfill completed minutes [earliest_allowed .. last_completed] on strict 60s grid
                cnt, latest = self._pull_chunks(store, q, earliest_allowed, last_completed, now, mark_backfilled=True)
                appended_total += cnt
                if latest is not None:
                    wm_aligned = math.floor(latest / self.step_s) * self.step_s
                    store.set_query_watermark(q.kind, wm_aligned)
            else:
                # Snap any legacy off-grid watermark (e.g. ending in :20) onto completed 60s grid
                wm_aligned = min(math.floor(wm / self.step_s) * self.step_s, last_completed)
                if wm != wm_aligned:
                    store.set_query_watermark(q.kind, wm_aligned)
                start = max(earliest_allowed, wm_aligned + self.step_s)
                if start <= last_completed:
                    cnt, latest = self._pull_chunks(store, q, start, last_completed, now, mark_backfilled=False)
                    appended_total += cnt
                    if latest is not None:
                        store.set_query_watermark(q.kind, math.floor(latest / self.step_s) * self.step_s)

            # Always write the current in-progress minute bucket `grid_now` from live query_instant(now)
            # LAST so the tail sample is strictly real-time and never overwritten by an older range point!
            try:
                for raw_m, _, v in self.query_instant(instant_expr, now=now):
                    labels = _filter_labels(raw_m, q.keep_labels)
                    if not labels:
                        continue
                    _, is_bf = store.series_state(q.kind, labels)
                    if not is_bf:
                        bf_cnt, _ = self._pull_chunks(store, q, earliest_allowed, last_completed, now, mark_backfilled=True)
                        appended_total += bf_cnt
                    store.append(
                        q.kind,
                        labels,
                        [grid_now],
                        [v],
                        now=now,
                        align_step_s=float(self.step_s),
                        backfilled=True,
                    )
                    appended_total += 1
            except Exception as exc:
                log.warning("live instant refresh lỗi cho %s: %s", q.kind, type(exc).__name__)

            # Catch any series discovered during _pull_chunks that still lacks backfilled=True
            unbackfilled = [s for s in store.load_by_kind(q.kind) if not s.backfilled]
            if unbackfilled:
                bf_cnt, _ = self._pull_chunks(store, q, earliest_allowed, last_completed, now, mark_backfilled=True)
                appended_total += bf_cnt
                for s in unbackfilled:
                    store.mark_backfilled(q.kind, s.labels)

        store.prune(now)
        return appended_total
