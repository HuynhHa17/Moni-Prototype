"""Fail-Open path (spec v12, section 3.1, item 3).

Used when Ingest, the Correlator or the Notifier hits a database error or an
unexpected exception. This module never imports ``store``: nothing here can
touch PostgreSQL.

* Deduplicates in RAM by ``(fingerprint, starts_at)`` so Alertmanager's
  resends (every 5 minutes, or right away after a 5xx) do not spam.
* Sends the raw alert to Telegram with a ``[FAIL-OPEN]`` tag, through the
  same rate limiter as the Notifier.
* Appends one JSON line per change to ``failopen.wal`` with the
  ``message_id`` it got, fsynced, so the Reconciler can later upgrade that
  very message into the proper incident card with ``editMessageText``.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
import threading

from core.clock import format_time

log = logging.getLogger("failopen")

TAG = "[FAIL-OPEN]"
_WAL_FIELDS = ("status", "fingerprint", "starts_at", "ends_at", "alertname", "host",
               "service", "severity", "labels", "annotations")


DB_REASON = "Engine chưa ghi được CSDL"


def raw_text(alert: dict, reason: str = DB_REASON) -> str:
    status = "✅ RESOLVED" if alert.get("status") == "resolved" else "🔥 FIRING"
    severity = (alert.get("severity") or "?").upper()
    lines = [f"{TAG} {status} [{severity}] {alert.get('alertname')}"]
    lines.append(f"host: {alert.get('host') or '-'} · service: {alert.get('service') or '-'}")
    summary = (alert.get("annotations") or {}).get("summary")
    if summary:
        lines.append(str(summary))
    lines.append(f"startsAt {alert.get('starts_at')}")
    lines.append(f"{reason}; thẻ sự cố đầy đủ sẽ thay tin này khi Engine xử lý lại được.")
    return "\n".join(lines)


class FailOpen:
    def __init__(self, telegram, chat_id: str, wal_path: str | Path, clock):
        self.telegram = telegram
        self.chat_id = chat_id
        self.wal_path = Path(wal_path)
        self.clock = clock
        self._seen: dict[tuple[str, str], dict] = {}   # key -> {"status", "message_id"}
        self._lock = threading.Lock()
        self.sent = 0
        self.edits = 0
        self.wal_errors = 0
        self._load_wal()

    # -- WAL ------------------------------------------------------------------

    def _load_wal(self) -> None:
        """Rebuild deduplication state from an un-replayed failopen.wal after a restart."""
        for record in read_wal(self.wal_path):
            fp = record.get("fingerprint")
            starts = record.get("starts_at")
            if fp and starts:
                self._seen[(fp, starts)] = {
                    "status": record.get("status"),
                    "message_id": record.get("message_id"),
                }

    def _append(self, record: dict) -> None:
        line = json.dumps(record, ensure_ascii=False, sort_keys=True) + "\n"
        try:
            with open(self.wal_path, "a", encoding="utf-8") as handle:
                handle.write(line)
                handle.flush()
                os.fsync(handle.fileno())
        except OSError as exc:
            self.wal_errors += 1
            log.error("cannot append to %s: %s", self.wal_path, exc)

    def has_backlog(self) -> bool:
        try:
            return self.wal_path.stat().st_size > 0
        except OSError:
            return False

    def forget(self, keys) -> None:
        """Drop RAM entries once the Reconciler has replayed them."""
        with self._lock:
            for key in keys:
                self._seen.pop(tuple(key), None)

    # -- handling ---------------------------------------------------------------

    def handle(self, alerts: list[dict], stage: str, known: dict | None = None,
               message_id: str | None = None, reason: str = DB_REASON) -> list[str]:
        """Deliver ``alerts`` without the database. Returns one outcome per alert.

        ``known`` maps ``(fingerprint, starts_at)`` to the ``message_id`` of a
        card the Notifier already sent; such alerts are only written to the
        WAL. ``message_id`` is a card that reached Telegram in this very batch
        just before the Notifier's database write failed: it covers every
        alert of the batch, so nothing is sent twice. ``reason`` is printed in
        the raw message, so a non-database failure is not reported as one.
        """
        known = known or {}
        outcomes = []
        for alert in alerts:
            key = (alert["fingerprint"], alert["starts_at"])
            with self._lock:
                seen = self._seen.get(key)
                if seen is not None and seen["status"] == alert["status"]:
                    outcomes.append("failopen_duplicate")
                    continue
                entry = self._seen.setdefault(key, {"status": None, "message_id": None})
                entry["status"] = alert["status"]
            existing = entry["message_id"] or message_id or known.get(key)
            sent_id = existing
            outcome = "failopen_logged"
            try:
                if existing is None and alert["status"] == "firing":
                    sent_id = self.telegram.send(self.chat_id, raw_text(alert, reason))
                    self.sent += 1
                    outcome = "failopen_sent"
                elif existing is not None and seen is not None and alert["status"] == "resolved":
                    # Our own raw message: show the resolution in place.
                    self.telegram.edit(self.chat_id, existing, raw_text(alert, reason))
                    self.edits += 1
                    outcome = "failopen_edited"
            except Exception as exc:  # Telegram down too: the WAL still keeps the alert
                log.error("fail-open could not reach Telegram for alertname=%s fingerprint=%s: %s",
                          alert.get("alertname"), alert["fingerprint"], exc)
                outcome = "failopen_unsent"
            with self._lock:
                entry["message_id"] = sent_id
            record = {k: alert.get(k) for k in _WAL_FIELDS}
            record.update({"message_id": sent_id, "chat_id": self.chat_id, "stage": stage, "reason": reason,
                           "logged_at": format_time(self.clock.now())})
            self._append(record)
            outcomes.append(outcome)
        return outcomes


def read_wal(path: str | Path) -> list[dict]:
    """Records of a WAL file, skipping a torn last line after a crash."""
    records = []
    try:
        text = Path(path).read_text(encoding="utf-8")
    except FileNotFoundError:
        return records
    for number, line in enumerate(text.splitlines(), 1):
        if not line.strip():
            continue
        try:
            records.append(json.loads(line))
        except ValueError:
            log.warning("%s line %d is not JSON (torn write?), skipped", path, number)
    return records
