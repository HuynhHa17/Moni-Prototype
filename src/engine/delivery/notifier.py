"""Notifier: Async Coalescing Incident Card Publisher & Delivery Ledger (spec v12, section 3.1).

* Sends the first card of an incident at once (0 s buffer) and records ``message_id`` in ``notifications``.
* Coalesces bursts of subsequent updates into ``editMessageText`` (3 s quiet window, 5 s max wait).
* Adds one ringing ``reply`` when an open incident rises to ``CRITICAL``.
* Applies exponential backoff on permanent Telegram refusals (400/401/403) and persists every call
  to ``notification_log``.

Low-level Telegram HTTP transport lives in ``delivery.telegram`` and SRE card presentation lives
in ``delivery.cards`` (re-exported here for callers).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
import logging
import threading

from core.clock import format_time, parse_time
from delivery.cards import (
    LOG_DASHBOARD,
    LOG_HOST_NODES,
    LOG_LOOKBACK_S,
    LOG_SERVICE_OF,
    SIMULATED_SUFFIX,
    VN_TZ,
    _render_anomaly,
    card_reply_markup,
    log_link,
    noc_stage_of,
    render_card,
    text_hash,
)
from delivery.telegram import (
    BACKOFF_MAX,
    BACKOFF_START,
    MAX_ATTEMPTS,
    PERMANENT_CODES,
    LogOnlyTelegram,
    RateLimitedTelegram,
    TelegramBackoff,
    TelegramChatMigrated,
    TelegramClient,
    TelegramError,
    TelegramNetworkError,
    TelegramRetryAfter,
    TokenBucket,
    is_telegram_id,
    log_telegram_error,
)
from storage import store

__all__ = [
    "BACKOFF_MAX",
    "BACKOFF_START",
    "CHANNEL",
    "COALESCE_MAX",
    "COALESCE_QUIET",
    "Card",
    "LOG_DASHBOARD",
    "LOG_HOST_NODES",
    "LOG_LOOKBACK_S",
    "LOG_SERVICE_OF",
    "LogOnlyTelegram",
    "MAX_ATTEMPTS",
    "Notifier",
    "NotifierStoreError",
    "PERMANENT_CODES",
    "PendingEdit",
    "RateLimitedTelegram",
    "SEND_LOG_MAX",
    "SEVERITY_RANK",
    "SIMULATED_SUFFIX",
    "TelegramBackoff",
    "TelegramChatMigrated",
    "TelegramClient",
    "TelegramError",
    "TelegramNetworkError",
    "TelegramRetryAfter",
    "TokenBucket",
    "VN_TZ",
    "_render_anomaly",
    "card_reply_markup",
    "is_telegram_id",
    "log_link",
    "log_telegram_error",
    "noc_stage_of",
    "render_card",
    "text_hash",
]

log = logging.getLogger("notifier")

CHANNEL = "telegram"
SEND_LOG_MAX = 1000
COALESCE_QUIET = 3.0
COALESCE_MAX = 5.0
SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


class NotifierStoreError(Exception):
    """The database failed inside the Notifier. ``message_id`` is set when the card reached Telegram."""

    def __init__(self, incident_id, message_id, cause):
        super().__init__(f"notifier store error for incident {incident_id}: {cause}")
        self.incident_id = incident_id
        self.message_id = message_id


@dataclass
class Card:
    message_id: str
    sent_hash: str | None
    severity: str = "warning"
    persisted: bool = True


@dataclass
class PendingEdit:
    text: str
    first: float
    due: float
    severity: str = "warning"
    reply_markup: dict | None = None


@dataclass
class Notifier:
    telegram: object
    chat_id: str
    clock: object
    quiet: float = COALESCE_QUIET
    max_wait: float = COALESCE_MAX
    cards: dict = field(default_factory=dict)
    pending: dict = field(default_factory=dict)
    sent: int = 0
    edits: int = 0
    replies: int = 0

    def __post_init__(self):
        self._lock = threading.RLock()
        self._inflight_new: dict[int, tuple[str, str]] = {}
        self._markups: dict[int, dict | None] = {}
        self._send_log: deque = deque(maxlen=SEND_LOG_MAX)
        self._backoff: dict = {}
        self._meta: dict = {}

    # -- C1: notification_log ----------------------------------------------------

    def _remember(self, incident_id, root, root_locked) -> None:
        if root is not None:
            with self._lock:
                self._meta[incident_id] = (root, None if root_locked is None else bool(root_locked))

    def _tg(self, action: str, incident_id, text: str, call, kind: str = "card", severity=None):
        now = self.clock.now()
        with self._lock:
            waiting = self._backoff.get(incident_id)
        if waiting is not None and now < waiting[0]:
            raise TelegramBackoff(f"incident #{incident_id} waits until +{waiting[0] - now:.0f}s")
        try:
            result = call()
        except TelegramError as exc:
            self._note(action, incident_id, text, False, f"{type(exc).__name__}: {str(exc)[:200]}", kind, severity)
            self._wait_after(incident_id, exc)
            raise
        with self._lock:
            self._backoff.pop(incident_id, None)
        self._note(action, incident_id, text, True, None, kind, severity)
        return result

    def _wait_after(self, incident_id, exc: TelegramError) -> None:
        now = self.clock.now()
        with self._lock:
            if isinstance(exc, TelegramRetryAfter):
                last = (self._backoff.get(incident_id) or (0.0, 0.0))[1]
                self._backoff[incident_id] = (now + exc.retry_after, last)
            elif exc.code in PERMANENT_CODES:
                last = (self._backoff.get(incident_id) or (0.0, 0.0))[1]
                delay = min(BACKOFF_MAX, max(BACKOFF_START, last * 2))
                self._backoff[incident_id] = (now + delay, delay)

    def _note(self, action, incident_id, text, ok, error, kind="card", severity=None) -> None:
        channel = CHANNEL if getattr(self.telegram, "real", True) else f"{CHANNEL}-logonly"
        with self._lock:
            root, locked = self._meta.get(incident_id, (None, None))
            ring = kind in ("card", "reply")
            self._send_log.append((incident_id, channel, action, ok, error,
                                   _stamp(self.clock), text_hash(text),
                                   kind, ring, root, locked, severity, text))

    def save_send_log(self, conn) -> None:
        if conn is None:
            return
        with self._lock:
            rows = list(self._send_log)
            self._send_log.clear()
        if not rows:
            return
        for done, row in enumerate(rows):
            try:
                store.insert_notification_log(conn, [row])
            except Exception as exc:
                left = rows[done:]
                log.warning("không ghi được %d dòng notification_log, giữ lại thử sau: %s",
                            len(left), type(exc).__name__)
                with self._lock:
                    self._send_log.extendleft(reversed(left))
                return

    def _save_send_log_with(self, conn_factory) -> None:
        if conn_factory is None or not self._send_log:
            return
        try:
            conn = conn_factory()
        except Exception as exc:
            log.warning("không mở được DB để ghi notification_log: %s", type(exc).__name__)
            return
        try:
            self.save_send_log(conn)
        finally:
            conn.close()

    # -- lookups --------------------------------------------------------------

    def card(self, conn, incident_id) -> Card | None:
        with self._lock:
            cached = self.cards.get(incident_id)
        if cached is not None:
            return self._usable(incident_id, cached)
        try:
            row = store.get_card_state(conn, incident_id, CHANNEL)
        except Exception as exc:
            raise NotifierStoreError(incident_id, None, exc) from exc
        if row is None:
            return None
        card = Card(message_id=row["message_id"], sent_hash=row["sent_hash"], severity=row["severity"])
        with self._lock:
            card = self.cards.setdefault(incident_id, card)
        return self._usable(incident_id, card)

    def _usable(self, incident_id, card: Card) -> Card | None:
        if card is None or is_telegram_id(card.message_id) or not getattr(self.telegram, "real", True):
            return card
        log.info("sự cố %s: thẻ %s chưa từng lên Telegram, sẽ gửi thẻ mới", incident_id, card.message_id)
        with self._lock:
            if self.cards.get(incident_id) is card:
                del self.cards[incident_id]
            self.pending.pop(incident_id, None)
        return None

    def message_of(self, incident_id) -> str | None:
        card = self.cards.get(incident_id)
        return card.message_id if card else None

    def restore(self, rows: list[dict]) -> None:
        real = getattr(self.telegram, "real", True)
        with self._lock:
            for row in rows:
                msg_id = row["message_id"]
                if not is_telegram_id(msg_id) and real:
                    continue
                inc_id = row["incident_id"]
                self.cards[inc_id] = Card(
                    message_id=msg_id,
                    sent_hash=row["sent_hash"],
                    severity=row["severity"],
                )
                if row.get("pending_text") is not None and row.get("pending_first") and row.get("pending_due"):
                    self.pending[inc_id] = PendingEdit(
                        text=row["pending_text"],
                        first=parse_time(row["pending_first"]),
                        due=parse_time(row["pending_due"]),
                        severity=row.get("pending_severity") or row["severity"],
                    )

    def _persist(self, conn, incident_id, card: Card) -> None:
        try:
            store.upsert_notification(conn, incident_id, CHANNEL, card.message_id,
                                      card.sent_hash or "", _stamp(self.clock),
                                      severity=card.severity)
            card.persisted = True
        except Exception as exc:
            card.persisted = False
            raise NotifierStoreError(incident_id, card.message_id, exc) from exc

    def _persist_pending(self, conn, incident_id, card: Card, pending: PendingEdit) -> None:
        if conn is None:
            return
        try:
            store.set_pending_notification(
                conn, incident_id, CHANNEL, card.severity,
                pending.text, format_time(pending.first), format_time(pending.due),
                pending.severity, _stamp(self.clock),
            )
            card.persisted = True
        except Exception as exc:
            card.persisted = False
            raise NotifierStoreError(incident_id, card.message_id, exc) from exc

    def _clear_pending(self, conn, incident_id) -> None:
        if conn is None:
            return
        try:
            store.clear_pending_notification(conn, incident_id, CHANNEL, _stamp(self.clock))
        except Exception as exc:
            raise NotifierStoreError(incident_id, self.message_of(incident_id), exc) from exc

    # -- publishing ------------------------------------------------------------

    def publish(self, conn, incident_id, text: str, severity: str = "warning",
                resolved: bool = False,
                kind: str = "incident",
                deferred_sends: list | None = None,
                root: str | None = None, root_locked: bool | None = None,
                ring_on_critical: bool = True,
                reply_markup: dict | None = None) -> str:
        severity = (severity or "warning").lower()
        self._remember(incident_id, root, root_locked)
        with self._lock:
            self._markups[incident_id] = reply_markup
        card = self.card(conn, incident_id)
        if card is None:
            if deferred_sends is not None:
                with self._lock:
                    for idx, entry in enumerate(deferred_sends):
                        if entry[0] == "new" and entry[1] == incident_id:
                            deferred_sends[idx] = ("new", incident_id, text, severity, None)
                            self._inflight_new[incident_id] = (text, severity)
                            return "deferred"
                    if incident_id in self._inflight_new:
                        inflight_text, _ = self._inflight_new[incident_id]
                        if text != inflight_text:
                            now = self.clock.now()
                            pending = self.pending.get(incident_id)
                            if pending is None:
                                self.pending[incident_id] = PendingEdit(text, now, now + self.quiet, severity, reply_markup)
                            else:
                                pending.text = text
                                pending.severity = severity
                                pending.reply_markup = reply_markup
                                pending.due = min(now + self.quiet, pending.first + self.max_wait)
                            return "queued"
                        return "unchanged"
                    self._inflight_new[incident_id] = (text, severity)
                deferred_sends.append(("new", incident_id, text, severity, None))
                return "deferred"
            try:
                message_id = self._tg("send", incident_id, text,
                                      lambda: self._send_card(text, reply_markup),
                                      kind="card", severity=severity)
            finally:
                self.save_send_log(conn)
            self.sent += 1
            card = Card(message_id=message_id, sent_hash=text_hash(text), severity=severity)
            with self._lock:
                self.cards[incident_id] = card
            self._persist(conn, incident_id, card)
            return "sent"

        severity_changed = False
        if SEVERITY_RANK.get(severity, 1) > SEVERITY_RANK.get(card.severity, 1):
            if severity == "critical" and not resolved and ring_on_critical:
                noun = "Bất thường" if kind == "anomaly" else "Sự cố"
                reply_text = f"‼️ {noun} #{incident_id} tăng lên CRITICAL"
                if deferred_sends is not None:
                    deferred_sends.append(("reply", incident_id, reply_text, severity, card.message_id))
                else:
                    try:
                        self._tg("send", incident_id, reply_text,
                                 lambda: self.telegram.send(self.chat_id, reply_text, reply_to=card.message_id),
                                 kind="reply", severity=severity)
                    finally:
                        self.save_send_log(conn)
                    self.replies += 1
            card.severity = severity
            severity_changed = True

        digest = text_hash(text)
        now = self.clock.now()
        with self._lock:
            if digest == card.sent_hash:
                had_pending = self.pending.pop(incident_id, None) is not None
                if had_pending or severity_changed:
                    self._persist(conn, incident_id, card)
                return "unchanged"
            pending = self.pending.get(incident_id)
            if pending is None:
                pending = PendingEdit(text, now, now + self.quiet, severity, reply_markup)
                self.pending[incident_id] = pending
            else:
                pending.text = text
                pending.severity = severity
                pending.reply_markup = reply_markup
                pending.due = min(now + self.quiet, pending.first + self.max_wait)
        self._persist_pending(conn, incident_id, card, pending)
        return "queued"

    def _send_card(self, text: str, reply_markup: dict | None) -> str:
        if reply_markup is not None and getattr(self.telegram, "supports_markup", False):
            return self.telegram.send(self.chat_id, text, reply_markup=reply_markup)
        return self.telegram.send(self.chat_id, text)

    def _edit_card(self, message_id: str, text: str, reply_markup: dict | None) -> None:
        if reply_markup is not None and getattr(self.telegram, "supports_markup", False):
            self.telegram.edit(self.chat_id, message_id, text, reply_markup=reply_markup)
            return
        self.telegram.edit(self.chat_id, message_id, text)

    def announce(self, conn, incident_id, text: str, severity: str = "warning",
                 deferred_sends: list | None = None,
                 root: str | None = None, root_locked: bool | None = None) -> None:
        self._remember(incident_id, root, root_locked)
        card = self.card(conn, incident_id)
        if card is None:
            return
        if deferred_sends is not None:
            deferred_sends.append(("reply", incident_id, text, severity, card.message_id))
            return
        try:
            self._tg("send", incident_id, text,
                     lambda: self.telegram.send(self.chat_id, text, reply_to=card.message_id),
                     kind="reply", severity=severity)
        finally:
            self.save_send_log(conn)
        self.replies += 1

    def deliver_deferred(self, sends: list, conn_factory, metrics=None) -> None:
        if not sends:
            return
        sent_cards = []
        for kind, incident_id, text, severity, reply_to in sends:
            try:
                if kind == "new":
                    with self._lock:
                        markup = self._markups.get(incident_id)
                    message_id = self._tg("send", incident_id, text,
                                          lambda m=markup, t=text: self._send_card(t, m),
                                          kind="card", severity=severity)
                    self.sent += 1
                    card = Card(message_id=message_id, sent_hash=text_hash(text), severity=severity, persisted=False)
                    with self._lock:
                        self.cards[incident_id] = card
                        self._inflight_new.pop(incident_id, None)
                    sent_cards.append((incident_id, card))
                else:
                    self._tg("send", incident_id, text,
                             lambda: self.telegram.send(self.chat_id, text, reply_to=reply_to),
                             kind="reply", severity=severity)
                    self.replies += 1
            except TelegramError as exc:
                if kind == "new":
                    with self._lock:
                        self._inflight_new.pop(incident_id, None)
                if metrics is not None:
                    metrics.inc_telegram_error(exc.reason)
                log_telegram_error(incident_id, exc)
            except BaseException:
                if kind == "new":
                    with self._lock:
                        self._inflight_new.pop(incident_id, None)
                raise
        if sent_cards:
            conn = conn_factory()
            try:
                self.save_send_log(conn)
                for incident_id, card in sent_cards:
                    self._persist(conn, incident_id, card)
            finally:
                conn.close()
        else:
            self._save_send_log_with(conn_factory)

    def _edit_now(self, card: Card, text: str, incident_id=None, reply_markup: dict | None = None) -> None:
        if reply_markup is None and incident_id is not None:
            with self._lock:
                reply_markup = self._markups.get(incident_id)
        self._tg("edit", incident_id, text,
                 lambda: self._edit_card(card.message_id, text, reply_markup),
                 kind="edit", severity=card.severity)
        self.edits += 1
        card.sent_hash = text_hash(text)

    def flush(self, conn_factory=None, force: bool = False) -> int:
        now = self.clock.now()
        with self._lock:
            due = [(iid, p) for iid, p in self.pending.items() if force or p.due <= now]
            for iid, _ in due:
                self.pending.pop(iid, None)
        done = 0
        for incident_id, edit in due:
            card = self.cards.get(incident_id)
            if card is None:
                continue
            if text_hash(edit.text) == card.sent_hash:
                continue
            try:
                self._edit_now(card, edit.text, incident_id, reply_markup=edit.reply_markup)
                card.persisted = False
                done += 1
            except TelegramError as exc:
                log.warning("edit of incident %s failed, will retry: %s", incident_id, exc)
                with self._lock:
                    self.pending.setdefault(incident_id, PendingEdit(edit.text, now, now + self.quiet,
                                                                     edit.severity, edit.reply_markup))
        self._save_send_log_with(conn_factory)
        self._save_unpersisted(conn_factory)
        return done

    def _save_unpersisted(self, conn_factory) -> None:
        dirty = [(iid, c) for iid, c in list(self.cards.items()) if not c.persisted]
        if not dirty or conn_factory is None:
            return
        try:
            conn = conn_factory()
        except Exception as exc:
            log.warning("cannot save %d notification hash(es) yet: %s", len(dirty), exc)
            return
        try:
            for incident_id, card in dirty:
                try:
                    self._persist(conn, incident_id, card)
                except NotifierStoreError as exc:
                    log.warning("%s", exc)
                    return
        finally:
            conn.close()

    def next_due(self) -> float | None:
        with self._lock:
            return min((p.due for p in self.pending.values()), default=None)


def _stamp(clock) -> str:
    return format_time(clock.now())
