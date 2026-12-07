"""Self-healing after a restart or a database outage (spec v12, section 3.1).

``startup()`` runs three steps once the Engine is up:

1. ``replay_wal``: read ``failopen.wal``, run its alerts through the normal
   pipeline and let the incident cards take over the very ``[FAIL-OPEN]``
   messages with ``editMessageText`` (no new message). The WAL is kept until
   the replay succeeded.
2. ``catch_up``: ``GET /api/v2/alerts`` on Alertmanager for alerts that fired
   while the Engine was down.
3. ``close_stale``: an episode still firing in the database but no longer
   active in Alertmanager is closed only if Prometheus confirms ``up == 1``
   for its host. With no data, or ``up == 0``, it turns UNKNOWN instead:
   no data never means healthy.
"""

from __future__ import annotations

from collections import OrderedDict
import json
import logging
import os
from pathlib import Path
import urllib.error
import urllib.parse
import urllib.request

from core.clock import format_time, parse_time
from storage import store
from storage.failopen import read_wal

log = logging.getLogger("reconciler")

WATCHDOG = "Watchdog"
# Routed by Alertmanager to telegram-direct, never to the Engine: catching
# them up would open incident cards that nothing ever resolves.
BYPASS_ALERTS = frozenset({"EngineDown", "EngineLagging", "EngineFailOpen"})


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

    # -- 1. failopen.wal ---------------------------------------------------------------

    def replay_wal(self) -> dict:
        """Upgrade every [FAIL-OPEN] message into its incident card.

        Raises if the database is still down; the WAL is then left untouched.
        """
        engine = self.engine
        path = Path(engine.failopen.wal_path)
        with engine._lock:  # no Fail-Open append can slip in between read and rotate
            records = read_wal(path)
            if not records:
                return {"replayed": 0}
            latest: OrderedDict = OrderedDict()
            adopt: dict = {}
            for record in records:
                key = (record["fingerprint"], record["starts_at"])
                latest[key] = record
                if record.get("message_id") and key not in adopt:
                    adopt[key] = str(record["message_id"])
            alerts = [{
                "status": r["status"], "fingerprint": r["fingerprint"], "starts_at": r["starts_at"],
                "ends_at": r.get("ends_at"), "alertname": r["alertname"], "host": r.get("host"),
                "service": r.get("service"), "severity": r.get("severity"),
                "labels": r.get("labels") or {"alertname": r["alertname"]},
                "annotations": r.get("annotations") or {},
            } for r in latest.values()]
            engine.process("failopen-replay", alerts, adopt=adopt, replay=True)
            engine.notifier.flush(engine.connect)
            done = path.with_name(path.name + ".replayed")
            os.replace(path, done)
            engine.failopen.forget(latest.keys())
        report = {"replayed": len(alerts), "adopted": len(adopt), "archived_to": str(done)}
        log.info("đã phát lại failopen.wal: %s", report)
        return report

    # -- 2. Alertmanager catch-up --------------------------------------------------------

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
        try:
            report["wal"] = self.replay_wal()
        except Exception as exc:
            log.warning("failopen.wal để dành tới khi CSDL sống lại: %s", exc)
            report["wal"] = {"error": str(exc)}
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
