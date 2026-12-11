"""Self-healing after a restart or a database outage (spec v12, section 3.1).

``startup()`` runs two steps once the Engine is up:

1. ``catch_up``: ``GET /api/v2/alerts`` on Alertmanager for alerts that fired
   while the Engine was down.
2. ``close_stale``: an episode still firing in the database but no longer
   active in Alertmanager is closed only if Prometheus confirms ``up == 1``
   for its host. With no data, or ``up == 0``, it turns UNKNOWN instead:
   no data never means healthy.
"""

from __future__ import annotations

import json
import logging
import urllib.error
import urllib.parse
import urllib.request

from core.clock import format_time, parse_time
from storage import store

log = logging.getLogger("reconciler")

WATCHDOG = "Watchdog"
# Routed by Alertmanager to telegram-direct, never to the Engine: catching
# them up would open incident cards that nothing ever resolves.
# L12: AlertmanagerNotificationFailed is about the path to the Engine: telegram-direct only.
BYPASS_ALERTS = frozenset({"EngineDown", "EngineLagging", "EngineFailOpenRelay", "EngineTelegramSendFailing",
                           "AlertmanagerNotificationFailed"})


def _key(fingerprint: str, starts_at: str) -> tuple:
    """Same instant, whatever the precision of the text (see app.episode_key)."""
    try:
        return fingerprint, round(parse_time(starts_at), 3)
    except (TypeError, ValueError):
        return fingerprint, starts_at


def _promql_string(value: str) -> str:
    return value.replace("\\", "\\\\").replace('"', '\\"')


class Reconciler:
    def __init__(self, engine, normalize, alertmanager_url: str = "", prometheus_url: str = "",
                 opener=None, timeout: float = 5.0):
        self.engine = engine
        self.normalize = normalize
        self.alertmanager_url = (alertmanager_url or "").rstrip("/")
        self.prometheus_url = (prometheus_url or "").rstrip("/")
        self._open = opener or urllib.request.urlopen
        self.timeout = timeout
        self.last_report: dict = {}

    # -- HTTP -----------------------------------------------------------------------

    def _get_json(self, url: str):
        with self._open(url, timeout=self.timeout) as response:
            return json.loads(response.read().decode("utf-8"))

    # -- 1. Alertmanager catch-up --------------------------------------------------------

    def active_alerts(self) -> list[dict] | None:
        """Alerts Alertmanager holds as active, normalized; None if it cannot be asked."""
        if not self.alertmanager_url:
            return None
        url = f"{self.alertmanager_url}/api/v2/alerts?active=true&silenced=true&inhibited=true"
        try:
            body = self._get_json(url)
        except (OSError, ValueError, urllib.error.URLError) as exc:
            log.warning("không hỏi được Alertmanager /api/v2/alerts: %s", exc)
            return None
        alerts = []
        for index, raw in enumerate(body if isinstance(body, list) else []):
            labels = raw.get("labels") or {}
            if labels.get("alertname") == WATCHDOG or labels.get("alertname") in BYPASS_ALERTS:
                continue
            try:
                alerts.append(self.normalize({
                    "status": "firing", "fingerprint": raw.get("fingerprint"),
                    "startsAt": raw.get("startsAt"), "endsAt": None,
                    "labels": labels, "annotations": raw.get("annotations") or {},
                }, index))
            except ValueError as exc:
                log.warning("bỏ qua cảnh báo không hợp lệ từ Alertmanager: %s", exc)
        return alerts

    def catch_up(self) -> list[dict] | None:
        alerts = self.active_alerts()
        if alerts:
            self.engine.process("reconcile-catch-up", alerts)
        return alerts

    # -- 3. stale episodes ---------------------------------------------------------------

    def host_up(self, host: str | None) -> bool | None:
        """True if every ``up`` series of the host is 1, False if one is 0, None without data."""
        if not host or not self.prometheus_url:
            return None
        query = urllib.parse.urlencode({"query": f'up{{host="{_promql_string(host)}"}}'})
        try:
            body = self._get_json(f"{self.prometheus_url}/api/v1/query?{query}")
        except (OSError, ValueError, urllib.error.URLError) as exc:
            log.warning("không hỏi được Prometheus up{host=%s}: %s", host, exc)
            return None
        if body.get("status") != "success":
            return None
        values = []
        for sample in (body.get("data") or {}).get("result", []):
            try:
                values.append(float(sample["value"][1]))
            except (KeyError, IndexError, TypeError, ValueError):
                continue
        if not values:
            return None
        return all(v == 1 for v in values)

    def close_stale(self, active: list[dict]) -> dict:
        active_keys = {_key(a["fingerprint"], a["starts_at"]) for a in active}
        conn = self.engine.connect()
        try:
            firing = store.firing_episodes(conn)
        finally:
            conn.close()
        closing, unknown = [], []
        now = format_time(self.engine.clock.now())
        for ep in firing:
            if _key(ep["fingerprint"], ep["starts_at"]) in active_keys:
                continue
            if self.host_up(ep.get("host")) is True:
                closing.append({
                    "status": "resolved", "fingerprint": ep["fingerprint"], "starts_at": ep["starts_at"],
                    "ends_at": now, "alertname": ep["alertname"], "host": ep.get("host"),
                    "service": ep.get("service"), "severity": ep.get("severity"),
                    "labels": ep["labels"], "annotations": ep["annotations"],
                })
            else:
                unknown.append(ep["fingerprint"])
        if unknown:
            self.engine.mark_unknown(unknown)
        if closing:
            self.engine.process("reconcile-close", closing)
        if unknown:
            self.engine.refresh()
        return {"closed": len(closing), "unknown": len(unknown)}

    # -- all together -----------------------------------------------------------------

    def startup(self) -> dict:
        report: dict = {}
        active = self.catch_up()
        report["caught_up"] = None if active is None else len(active)
        if active is not None:
            try:
                report["stale"] = self.close_stale(active)
            except Exception as exc:
                log.warning("chưa đối chiếu được cảnh báo cũ: %s", exc)
                report["stale"] = {"error": str(exc)}
        self.last_report = report
        log.info("reconciler khởi động xong: %s", report)
        return report
