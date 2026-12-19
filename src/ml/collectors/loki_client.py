"""Incremental Loki HTTP LogQL collector for Moni-ML Step 2 (stdlib urllib only).

Design guarantees:
1. **Push-down LogQL aggregation**: Loki computes per-(host, service) 1-minute line counts
   inside its TSDB engine; raw log text never crosses the network into ``moni-ml``.
2. **Anti-leakage & non-simulated filtering**: excludes ``service="moni-chaos"`` (fault-injection
   markers written by ``demo.sh``) and ``service="gpu-sim"`` (simulated GPU container) directly
   in LogQL so evaluation benchmarks never leak ground truth or rely on simulated hardware.
3. **Dense 60s zero-filling**: Loki omits ``count_over_time`` points when count == 0. Active
   ``(host, service)`` pairs discovered from ``/loki/api/v1/series`` and ``RingStore`` are
   explicitly zero-filled on the 60s grid so quiet baselines (0 errors/min) converge cleanly.
4. **Anti-sawtooth live head**: completed minutes use ``/loki/api/v1/query_range`` while the
   current minute bucket ``grid_now`` is refreshed last via ``/loki/api/v1/query``.
"""

from __future__ import annotations

from dataclasses import dataclass
import json
import logging
import math
import urllib.parse
import urllib.request
from typing import Mapping, Sequence
import numpy as np

from storage.ring_store import DEFAULT_RETENTION_S, RingStore

log = logging.getLogger("moni_ml.loki")

EXCLUDED_LOG_SERVICES = frozenset({"", "moni-chaos", "gpu-sim"})
DEFAULT_LOKI_BACKFILL_S = 6.0 * 3600.0  # 6h cold-boot LogQL backfill (<1s on 2h chunks; RingStore retains 48h)


@dataclass(frozen=True)
class LokiQuerySpec:
    kind: str
    expr: str


STEP2_LOKI_QUERIES: tuple[LokiQuerySpec, ...] = (
    LokiQuerySpec(
        kind="log_total",
        expr='sum by (host, service) (count_over_time({host=~".+", service!~"|moni-chaos|gpu-sim"} [1m]))',
    ),
    LokiQuerySpec(
        kind="log_error",
        expr=(
            'sum by (host, service) (count_over_time({host=~".+", service!~"|moni-chaos|gpu-sim"} '
            '|~ "(?i)(error|fatal|panic|exception|oom|killed|refused|timeout|deadlock|corrupt|failed|'
            'invalid user|authentication failure|bad gateway|service unavailable)|\\"status\\":5[0-9]{2}" '
            '!~ "(?i)(error=nil|error=<nil>|errors=0|no error|0 errors|without error|err=null|failed=0)" [1m]))'
        ),
    ),
)


def _clean_pair(raw: Mapping[str, str]) -> tuple[str, str] | None:
    host = str(raw.get("host", "")).strip()
    svc = str(raw.get("service", "")).strip()
    if not host or svc in EXCLUDED_LOG_SERVICES:
        return None
    return host, svc


class LokiClient:
    """HTTP client for strict 60-second grid incremental LogQL metric pulls with zero-filling."""

    def __init__(
        self,
        base_url: str,
        step_s: int = 60,
        max_backfill_s: float = DEFAULT_LOKI_BACKFILL_S,
        chunk_s: float = 2.0 * 3600.0,
        timeout_s: float = 25.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.step_s = int(step_s)
        self.max_backfill_s = float(max_backfill_s)
        self.chunk_s = float(chunk_s)
        self.timeout_s = float(timeout_s)

    def _get_json(self, path: str, params: Sequence[tuple[str, str]] | Mapping[str, str]) -> dict:
        qs = urllib.parse.urlencode(params)
        url = f"{self.base_url}{path}?{qs}"
        with urllib.request.urlopen(url, timeout=self.timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def list_active_pairs(self, start_s: float, end_s: float) -> set[tuple[str, str]]:
        """Discover active ``(host, service)`` log streams from Loki within ``[start_s, end_s]``."""
        pairs: set[tuple[str, str]] = set()
        try:
            payload = self._get_json(
                "/loki/api/v1/series",
                [
                    ("match[]", '{host=~".+"}'),
                    ("start", f"{int(start_s * 1e9)}"),
                    ("end", f"{int(end_s * 1e9)}"),
                ],
            )
            for item in payload.get("data", []):
                pair = _clean_pair(item)
                if pair is not None:
                    pairs.add(pair)
        except Exception as exc:
            log.warning("loki series discovery lỗi: %s", type(exc).__name__)
        return pairs

    def query_instant(self, expr: str, now: float | None = None) -> dict[tuple[str, str], float]:
        params: dict[str, str] = {"query": expr}
        if now is not None:
            params["time"] = f"{int(now * 1e9)}"
        payload = self._get_json("/loki/api/v1/query", params)
        out: dict[tuple[str, str], float] = {}
        for item in payload.get("data", {}).get("result", []):
            pair = _clean_pair(item.get("metric", {}))
            val = item.get("value")
            if pair is None or not val or len(val) < 2:
                continue
            v = float(val[1])
            if math.isfinite(v):
                out[pair] = out.get(pair, 0.0) + max(0.0, v)
        return out

    def query_range(
        self,
        expr: str,
        start_s: float,
        end_s: float,
    ) -> dict[tuple[str, str], dict[float, float]]:
        payload = self._get_json(
            "/loki/api/v1/query_range",
            {
                "query": expr,
                "start": f"{int(start_s * 1e9)}",
                "end": f"{int(end_s * 1e9)}",
                "step": f"{self.step_s}s",
            },
        )
        out: dict[tuple[str, str], dict[float, float]] = {}
        for item in payload.get("data", {}).get("result", []):
            pair = _clean_pair(item.get("metric", {}))
            if pair is None:
                continue
            bucket = out.setdefault(pair, {})
            for raw_t, raw_v in item.get("values", []):
                t = math.floor(float(raw_t) / self.step_s) * self.step_s
                v = float(raw_v)
                if math.isfinite(t) and math.isfinite(v):
                    bucket[t] = bucket.get(t, 0.0) + max(0.0, v)
        return out

    def _pull_chunks_zero_filled(
        self,
        store: RingStore,
        q: LokiQuerySpec,
        active_pairs: set[tuple[str, str]],
        start_s: float,
        end_s: float,
        now: float,
        mark_backfilled: bool,
    ) -> tuple[int, float | None]:
        if start_s > end_s:
            return 0, None

        appended = 0
        latest_seen: float | None = None
        cursor = start_s
        while cursor <= end_s:
            chunk_end = min(end_s, cursor + self.chunk_s)
            grid_ts = np.arange(cursor, chunk_end + 0.5 * self.step_s, float(self.step_s), dtype=np.float64)
            if len(grid_ts) == 0:
                break
            try:
                sparse = self.query_range(q.expr, float(grid_ts[0]), float(grid_ts[-1]))
            except Exception as exc:
                log.warning("loki query_range lỗi cho %s [%.0f..%.0f]: %s", q.kind, cursor, chunk_end, type(exc).__name__)
                if chunk_end >= end_s:
                    break
                cursor = chunk_end + self.step_s
                continue

            all_pairs = set(active_pairs) | set(sparse.keys())
            grid_list = grid_ts.tolist()
            for host, svc in sorted(all_pairs):
                pts_map = sparse.get((host, svc), {})
                vals = [pts_map.get(t, 0.0) for t in grid_list]
                store.append(
                    q.kind,
                    {"host": host, "log_service": svc},
                    grid_list,
                    vals,
                    now=now,
                    align_step_s=float(self.step_s),
                    backfilled=mark_backfilled,
                )
                appended += len(grid_list)
            latest_seen = float(grid_ts[-1])

            if chunk_end >= end_s:
                break
            cursor = chunk_end + self.step_s

        return appended, latest_seen

    def sync_incremental(
        self,
        store: RingStore,
        now: float,
        queries: Sequence[LokiQuerySpec] = STEP2_LOKI_QUERIES,
    ) -> int:
        """Pull 60s-aligned completed LogQL counts + live instant head with dense zero-fill."""
        if not self.base_url:
            return 0

        grid_now = math.floor(float(now) / self.step_s) * self.step_s
        last_completed = grid_now - self.step_s
        earliest_allowed = math.ceil((grid_now - self.max_backfill_s) / self.step_s) * self.step_s

        # Union active Loki streams with any previously tracked (host, log_service) pairs in RingStore
        active_pairs = self.list_active_pairs(max(earliest_allowed, grid_now - 6 * 3600.0), float(now))
        for q in queries:
            for s in store.load_by_kind(q.kind):
                h = s.labels.get("host", "")
                svc = s.labels.get("log_service", "")
                if h and svc and svc not in EXCLUDED_LOG_SERVICES:
                    active_pairs.add((h, svc))

        appended_total = 0
        for q in queries:
            wm_key = f"loki:{q.kind}"
            wm = store.query_watermark(wm_key)
            if wm is None:
                cnt, latest = self._pull_chunks_zero_filled(
                    store, q, active_pairs, earliest_allowed, last_completed, now, mark_backfilled=True
                )
                appended_total += cnt
                if latest is not None:
                    store.set_query_watermark(wm_key, math.floor(latest / self.step_s) * self.step_s)
            else:
                wm_aligned = min(math.floor(wm / self.step_s) * self.step_s, last_completed)
                if wm != wm_aligned:
                    store.set_query_watermark(wm_key, wm_aligned)
                start = max(earliest_allowed, wm_aligned + self.step_s)
                if start <= last_completed:
                    cnt, latest = self._pull_chunks_zero_filled(
                        store, q, active_pairs, start, last_completed, now, mark_backfilled=False
                    )
                    appended_total += cnt
                    if latest is not None:
                        store.set_query_watermark(wm_key, math.floor(latest / self.step_s) * self.step_s)

            # Backfill any newly discovered stream pair before writing live head sample
            try:
                live_map = self.query_instant(q.expr, now=now)
                all_pairs = set(active_pairs) | set(live_map.keys())
                new_pairs: set[tuple[str, str]] = set()
                for host, svc in all_pairs:
                    _, is_bf = store.series_state(q.kind, {"host": host, "log_service": svc})
                    if not is_bf:
                        new_pairs.add((host, svc))
                if new_pairs:
                    bf_cnt, _ = self._pull_chunks_zero_filled(
                        store, q, new_pairs, earliest_allowed, last_completed, now, mark_backfilled=True
                    )
                    appended_total += bf_cnt

                for host, svc in sorted(all_pairs):
                    v = live_map.get((host, svc), 0.0)
                    store.append(
                        q.kind,
                        {"host": host, "log_service": svc},
                        [grid_now],
                        [v],
                        now=now,
                        align_step_s=float(self.step_s),
                        backfilled=True,
                    )
                    appended_total += 1
            except Exception as exc:
                log.warning("loki live instant refresh lỗi cho %s: %s", q.kind, type(exc).__name__)

        store.prune(now)
        return appended_total
