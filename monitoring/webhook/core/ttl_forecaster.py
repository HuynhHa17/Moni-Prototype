"""TTL forecaster (spec v12, section 3.1 step 3).

Asks the Prometheus HTTP API how long a buffering node can hold, using the
node's ``ttl_query`` from the topology (for example
``ups_battery_runtime_seconds{ups="ups-a"}``). The query must return seconds.

A failed query is not an Engine failure: the forecast degrades to ``None``
(shown as ``TTL = ?``) and the node is still reported AT_RISK. It never
triggers Fail-Open.
"""

from __future__ import annotations

import json
import logging
import math
import urllib.error
import urllib.parse
import urllib.request

log = logging.getLogger("ttl_forecaster")


class TtlForecaster:
    def __init__(self, prometheus_url: str = "", timeout: float = 3.0, opener=None):
        self.url = (prometheus_url or "").rstrip("/")
        self.timeout = timeout
        self._open = opener or urllib.request.urlopen
        self.failures = 0

    def query(self, promql: str) -> float | None:
        """Smallest finite, non-negative sample of an instant query, in seconds."""
        if not self.url or not promql:
            return None
        address = f"{self.url}/api/v1/query?{urllib.parse.urlencode({'query': promql})}"
        try:
            with self._open(address, timeout=self.timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except (OSError, ValueError, urllib.error.URLError) as exc:
            self.failures += 1
            log.warning("TTL query failed, reporting TTL = ?: %s", exc)
            return None
        if body.get("status") != "success":
            self.failures += 1
            log.warning("TTL query error, reporting TTL = ?: %s", body.get("error"))
            return None
        data = body.get("data") or {}
        values = []
        if data.get("resultType") == "vector":
            for sample in data.get("result", []):
                values.append(_number(sample.get("value", [None, None])[1]))
        elif data.get("resultType") == "scalar":
            values.append(_number((data.get("result") or [None, None])[1]))
        values = [v for v in values if v is not None and v >= 0]
        return min(values) if values else None

    def ttl_for(self, node) -> float | None:
        """TTL of a DAG node through its ``ttl_query``; None when it has none."""
        return self.query(getattr(node, "ttl_query", ""))


def _number(raw) -> float | None:
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return None
    return value if math.isfinite(value) else None


def format_ttl(ttl: float | None) -> str:
    """Human text for a card: ``TTL = 12m30s`` or ``TTL = ?``."""
    if ttl is None:
        return "TTL = ?"
    seconds = int(round(ttl))
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if hours:
        return f"TTL = {hours}h{minutes:02d}m"
    if minutes:
        return f"TTL = {minutes}m{seconds:02d}s"
    return f"TTL = {seconds}s"
