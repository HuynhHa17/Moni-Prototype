"""Incremental Prometheus HTTP collector for Moni-ML (stdlib urllib only).

Pulls only the delta ``[last_ts + step_s, now]`` since each query's watermark in
``RingStore``, capping initial backfill at 48 hours in 12-hour chunks with 60s resolution.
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


# Step 1 canonical queries covering hosts, containers, GPU, HTTP probes, CloudWatch, and TSDB.
STEP1_QUERIES: tuple[QuerySpec, ...] = (
    QuerySpec(
        kind="host_cpu",
        expr="node:cpu_usage_ratio:rate2m",
        keep_labels=("host", "environment"),
    ),
    QuerySpec(
        kind="host_mem",
        expr="node:memory_usage_ratio",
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
            'max by (host, container_label_com_docker_compose_project, '
            'container_label_com_docker_compose_service, name) ('
            'container_memory_working_set_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} '
            '/ ((container_spec_memory_limit_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} > 0) '
            'and (container_spec_memory_limit_bytes{job="cadvisor", name!="", container_label_com_docker_compose_service!=""} < 1e18)))'
        ),
        keep_labels=(
            "host",
            "container_label_com_docker_compose_project",
            "container_label_com_docker_compose_service",
            "name",
        ),
    ),
    QuerySpec(
        kind="gpu_temp",
        expr='DCGM_FI_DEV_GPU_TEMP{job="gpu"}',
        keep_labels=("host", "gpu", "service"),
    ),
    QuerySpec(
        kind="gpu_util",
        expr='DCGM_FI_DEV_GPU_UTIL{job="gpu"}',
        keep_labels=("host", "gpu", "service"),
    ),
    QuerySpec(
        kind="gpu_power",
        expr='DCGM_FI_DEV_POWER_USAGE{job="gpu"}',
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
    # Ensure GPU series always carry a DAG-resolvable service label (gpu-<index> or gpu-sim)
    if "gpu" in out and not out.get("service"):
        out["service"] = "gpu-sim" if out["gpu"] == "0" else f"gpu-{out['gpu']}"
    return out


class PromClient:
    """HTTP client for incremental 1-minute range pulls and 30-second instant snapshots."""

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

    def sync_incremental(
        self,
        store: RingStore,
        now: float,
        queries: Sequence[QuerySpec] = STEP1_QUERIES,
    ) -> int:
        """Pull only samples newer than ``store.query_watermark(q.kind)``."""
        if not self.base_url:
            return 0

        appended_total = 0
        earliest_allowed = now - self.max_backfill_s

        for q in queries:
            wm = store.query_watermark(q.kind)
            if wm is None:
                start = earliest_allowed
            else:
                start = max(earliest_allowed, wm + self.step_s)

            if now - start < self.step_s * 0.5:
                # Less than half a step elapsed: grab only an instant point if needed
                try:
                    for raw_m, t, v in self.query_instant(q.expr, now=now):
                        labels = _filter_labels(raw_m, q.keep_labels)
                        if labels:
                            store.append(q.kind, labels, [t], [v], now=now)
                            appended_total += 1
                except Exception as exc:
                    log.warning("instant query lỗi cho %s: %s", q.kind, exc)
                continue

            cursor = start
            latest_seen = wm
            while cursor <= now:
                chunk_end = min(now, cursor + self.chunk_s)
                try:
                    results = self.query_range(q.expr, cursor, chunk_end)
                except Exception as exc:
                    log.warning("query_range lỗi cho %s [%.0f..%.0f]: %s", q.kind, cursor, chunk_end, exc)
                    break

                for raw_m, ts_list, val_list in results:
                    labels = _filter_labels(raw_m, q.keep_labels)
                    if not labels:
                        continue
                    store.append(q.kind, labels, ts_list, val_list, now=now)
                    appended_total += len(ts_list)
                    if latest_seen is None or ts_list[-1] > latest_seen:
                        latest_seen = ts_list[-1]

                if chunk_end >= now:
                    break
                cursor = chunk_end + self.step_s

            if latest_seen is not None:
                store.set_query_watermark(q.kind, latest_seen)

        store.prune(now)
        return appended_total
