"""Self-healing after a restart or a database outage (spec v12, section 3.1; L16).

``startup()`` runs two steps once the Engine is up:

1. ``catch_up``: ``GET /api/v2/alerts`` on Alertmanager for alerts that fired
   while the Engine was down (matched by fingerprint into open episodes).
2. ``close_stale``: an episode still firing in the database whose fingerprint
   is no longer active in Alertmanager is tracked and closed after
   ``STALE_CLOSE_WAIT`` (longer than max ``for:`` + ``evaluation_interval``, so
   alerts still ``pending`` right after a Prometheus restart are not closed
   prematurely). Episodes still held by Alertmanager are untouched.
"""

from __future__ import annotations

import json
import logging
import threading
import urllib.error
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
# L16 (basis S): max rule `for:` (10m = 600s) + evaluation_interval (15s) +
# scrape_interval (15s) + 30s Alertmanager delivery margin = 660s (11m).
STALE_CLOSE_WAIT = 660.0
# L16 (basis S): periodic stale check interval (4 * evaluation_interval 15s = 60s),
# so episodes lost after a Prometheus-only restart are also discovered and closed.
RECONCILE_INTERVAL = 60.0
STALE_CLOSE_NOTE = "đóng do mất trạng thái sau khởi động lại"


class Reconciler:
    def __init__(self, engine, normalize, alertmanager_url: str = "", prometheus_url: str = "",
                 opener=None, timeout: float = 5.0, stale_wait: float = STALE_CLOSE_WAIT,
                 reconcile_interval: float = RECONCILE_INTERVAL):
        self.engine = engine
        self.normalize = normalize
        self.alertmanager_url = (alertmanager_url or "").rstrip("/")
        self.prometheus_url = (prometheus_url or "").rstrip("/")
        self._open = opener or urllib.request.urlopen
        self.timeout = timeout
        self.stale_wait = float(stale_wait)
        self.reconcile_interval = float(reconcile_interval)
        self.last_report: dict = {}
        self._lock = threading.Lock()
        self._pending_stale: dict[str, float] = {}  # fingerprint -> first seen missing (epoch s)
        self._needs_startup = False
        self._last_check: float | None = None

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

    # -- 2. stale episodes (L16) ---------------------------------------------------------

    def close_stale(self, active: list[dict]) -> dict:
        active_fps = {a["fingerprint"] for a in active}
        conn = self.engine.connect()
        try:
            firing = store.firing_episodes(conn)
        finally:
            conn.close()
        now = self.engine.clock.now()
        now_iso = format_time(now)
        firing_fps = {ep["fingerprint"] for ep in firing}
        closing = []
        closed_fps = set()
        pending = 0
        with self._lock:
            for fp in list(self._pending_stale):
                if fp not in firing_fps or fp in active_fps:
                    del self._pending_stale[fp]
            for ep in firing:
                fp = ep["fingerprint"]
                if fp in active_fps:
                    continue
                first_seen = self._pending_stale.get(fp)
                if first_seen is None:
                    first_seen = now
                    self._pending_stale[fp] = first_seen
                else:
                    try:
                        if ep.get("last_received_at") and parse_time(ep["last_received_at"]) > first_seen:
                            del self._pending_stale[fp]
                            continue
                    except (TypeError, ValueError):
                        pass
                if now - first_seen >= self.stale_wait:
                    annotations = dict(ep.get("annotations") or {})
                    annotations["close_note"] = STALE_CLOSE_NOTE
                    closing.append({
                        "status": "resolved", "fingerprint": fp, "starts_at": ep["starts_at"],
                        "ends_at": now_iso, "alertname": ep["alertname"], "host": ep.get("host"),
                        "service": ep.get("service"), "severity": ep.get("severity"),
                        "labels": ep["labels"], "annotations": annotations,
                    })
                    closed_fps.add(fp)
                else:
                    pending += 1
            for fp in closed_fps:
                self._pending_stale.pop(fp, None)
        if closing:
            self.engine.process("reconcile-close", closing)
        return {"closed": len(closing), "pending": pending}

    def check_stale(self) -> dict | None:
        """Called periodically by Engine.tick()/ticker to discover and close stale episodes."""
        if not self.alertmanager_url:
            return None
        now = self.engine.clock.now()
        with self._lock:
            needs_startup = self._needs_startup
            due_pending = any(now - first_seen >= self.stale_wait for first_seen in self._pending_stale.values())
            due_periodic = self._last_check is None or (now - self._last_check >= self.reconcile_interval)
        if needs_startup:
            return self.startup()
        if not due_pending and not due_periodic:
            return None
        if not due_pending:
            conn = self.engine.connect()
            try:
                has_firing = bool(store.firing_episodes(conn))
            finally:
                conn.close()
            if not has_firing:
                with self._lock:
                    self._last_check = now
                return None
        active = self.active_alerts()
        if active is None:
            return None
        with self._lock:
            self._last_check = now
        result = self.close_stale(active)
        if result.get("closed"):
            log.info("reconciler đóng sự cố mất trạng thái: %s", result)
        return result

    # -- all together -----------------------------------------------------------------

    def startup(self) -> dict:
        report: dict = {}
        active = self.catch_up()
        report["caught_up"] = None if active is None else len(active)
        with self._lock:
            self._needs_startup = active is None and bool(self.alertmanager_url)
            if active is not None:
                self._last_check = self.engine.clock.now()
        if active is not None:
            try:
                report["stale"] = self.close_stale(active)
            except Exception as exc:
                log.warning("chưa đối chiếu được cảnh báo cũ: %s", exc)
                report["stale"] = {"error": str(exc)}
        self.last_report = report
        log.info("reconciler khởi động xong: %s", report)
        return report
