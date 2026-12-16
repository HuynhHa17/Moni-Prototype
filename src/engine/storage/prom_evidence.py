"""L32 · E1: take a snapshot of raw ``up`` and ``probe_success`` from Prometheus.

Four instant queries (min and max over the last 30 s of each metric), merged per series.
The Engine stores the snapshot in the database before deciding from it
(core/evidence.py), so the decision can be replayed offline. Any error is raised to the
caller, which then decides as before L32.
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request

from core.evidence import Snapshot

WINDOW = "30s"
METRICS = ("up", "probe_success")


class PromEvidence:
    def __init__(self, prometheus_url: str, timeout: float = 2.0, opener=None):
        self.base = prometheus_url.rstrip("/")
        self.timeout = timeout
        self._open = opener or urllib.request.urlopen

    def _query(self, expr: str) -> list:
        url = f"{self.base}/api/v1/query?{urllib.parse.urlencode({'query': expr})}"
        with self._open(url, timeout=self.timeout) as resp:
            body = json.loads(resp.read().decode("utf-8"))
        if body.get("status") != "success":
            raise RuntimeError(f"Prometheus query failed: {body.get('error', '?')}")
        return body["data"]["result"]

    def take(self, now: float) -> Snapshot:
        series: dict = {}
        for metric in METRICS:
            for agg in ("min", "max"):
                for item in self._query(f"{agg}_over_time({metric}[{WINDOW}])"):
                    labels = {k: v for k, v in item["metric"].items() if k != "__name__"}
                    key = (metric, tuple(sorted(labels.items())))
                    entry = series.setdefault(key, {"metric": metric, "labels": labels})
                    entry[agg] = float(item["value"][1])
        out = [e for e in series.values() if "min" in e and "max" in e]
        out.sort(key=lambda e: (e["metric"], sorted(e["labels"].items())))
        return Snapshot(taken_at=float(now), series=out)
