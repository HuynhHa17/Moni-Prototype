"""Notifier: step 5 of the Engine (spec v12, section 3.1).

* The first card of an incident is sent at once (0 s buffer) and its
  ``message_id`` is kept in ``notifications``.
* Later changes rewrite that same message with ``editMessageText``. The
  ``last_sent_hash`` column skips edits whose text did not change (Telegram
  rejects them). Bursts of changes to one incident are folded into a single
  edit: an edit waits 3 s after the latest change, 5 s at most after the
  first one.
* A severity rise from warning to critical adds one short ``reply`` so the
  phone rings.
* Every call to Telegram goes through a per ``chat_id`` token bucket
  (1 message/s, 20 messages/min, edits included) and honours the
  ``retry_after`` of an HTTP 429.

The notifier only raises ``NotifierStoreError`` for a database failure; the
Engine then answers 500 and Alertmanager resends the batch.
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import json
import logging
import os
import threading
import urllib.parse
import urllib.error
import urllib.request

from core.clock import format_time, parse_time
from storage import store

log = logging.getLogger("notifier")

CHANNEL = "telegram"
SEND_LOG_MAX = 1000  # rows kept in memory while the database is unreachable
COALESCE_QUIET = 3.0   # an edit waits this long after the latest change...
COALESCE_MAX = 5.0     # ...but never longer than this after the first one
MAX_ATTEMPTS = 5
# L2 (basis S): a permanent refusal does not heal by itself; retrying every tick only
# floods Telegram and the log. Start at the tick (5 s), double, cap at 5 minutes.
PERMANENT_CODES = frozenset({400, 401, 403})
BACKOFF_START = 5.0
BACKOFF_MAX = 300.0

SEVERITY_RANK = {"info": 0, "warning": 1, "critical": 2}


# ---------------------------------------------------------------------------
# Telegram Bot API


class TelegramError(Exception):
    """Telegram refused a call for a reason other than rate limiting."""

    reason = "other"  # label of moni_engine_telegram_errors_total

    def __init__(self, message: str = "", code: int | None = None):
        super().__init__(message)
        self.code = code  # HTTP error_code from Telegram, None for network errors


class TelegramNetworkError(TelegramError):
    """L15: no answer from Telegram (timeout, DNS, connection refused).

    Retried at the next round without backoff; usually heals by itself, so the
    rule only fires when it lasts."""

    reason = "network"


class TelegramBackoff(TelegramError):
    """L2: the call was not made, the incident is waiting after a refusal.

    Not an error of its own (no metric, no notification_log row, no log line)."""

    reason = None


def is_telegram_id(message_id) -> bool:
    """True for a real Telegram message_id (an integer).

    ``LogOnlyTelegram`` hands out ``local-N``: such a card never reached
    Telegram and cannot be edited there.
    """
    try:
        int(str(message_id))
    except (TypeError, ValueError):
        return False
    return True


def _as_message_id(value, what: str) -> int:
    try:
        return int(str(value))
    except (TypeError, ValueError):
        raise TelegramError(f"{what} {value!r} is not a Telegram message_id") from None


class TelegramRetryAfter(TelegramError):
    reason = "rate_limited"

    def __init__(self, retry_after: float, description: str = ""):
        super().__init__(description or f"429 retry after {retry_after}s", code=429)
        self.retry_after = float(retry_after)


class TelegramChatMigrated(TelegramError):
    """L1: the group became a supergroup; Telegram names the new chat ID.

    The Engine never switches by itself: the operator updates TELEGRAM_CHAT_ID
    (Engine, Alertmanager and deadman share it)."""

    reason = "chat_migrated"

    def __init__(self, new_chat_id, description: str = ""):
        super().__init__(f"chat ID đã đổi thành {new_chat_id}, cập nhật TELEGRAM_CHAT_ID ({description})", code=400)
        self.new_chat_id = new_chat_id


def log_telegram_error(incident_id, exc: TelegramError) -> None:
    """A migrated chat is an ERROR the operator must act on; the rest are retried."""
    if isinstance(exc, TelegramBackoff):
        return
    if isinstance(exc, TelegramChatMigrated):
        log.error("Telegram: %s. Thẻ sự cố #%s chưa gửi được", exc, incident_id)
    else:
        log.warning("Telegram lỗi khi gửi thẻ sự cố #%s, thử lại ở vòng sau: %s", incident_id, exc)


class TelegramClient:
    """``sendMessage`` / ``editMessageText`` / ``getUpdates`` over the Bot HTTP API."""

    real = True
    supports_markup = True

    def __init__(self, token: str, api_base: str = "https://api.telegram.org",
                 timeout: float = 5.0, opener=None):
        if not token:
            raise ValueError("Telegram bot token is empty")
        self._base = f"{api_base.rstrip('/')}/bot{token}"
        self.timeout = timeout
        self._open = opener or urllib.request.urlopen

    def _call(self, method: str, payload: dict, timeout: float | None = None) -> dict | list:
        request = urllib.request.Request(
            f"{self._base}/{method}",
            data=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with self._open(request, timeout=self.timeout if timeout is None else timeout) as response:
                body = json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            try:
                body = json.loads(err.read().decode("utf-8"))
            except (OSError, ValueError):
                body = {"ok": False, "error_code": err.code, "description": str(err)}
        except (OSError, ValueError) as exc:
            # The token is part of the URL: never put the request URL in the error.
            raise TelegramNetworkError(f"{method} failed: {type(exc).__name__}") from None
        if body.get("ok"):
            res = body.get("result")
            return res if res is not None else {}
        description = str(body.get("description", ""))
        parameters = body.get("parameters") or {}
        if body.get("error_code") == 429:
            raise TelegramRetryAfter(parameters.get("retry_after", 1), description)
        if parameters.get("migrate_to_chat_id") is not None:
            raise TelegramChatMigrated(parameters["migrate_to_chat_id"], description)
        code = body.get("error_code")
        raise TelegramError(f"{method}: {code} {description}", code=code if isinstance(code, int) else None)

    def send(self, chat_id: str, text: str, reply_to: str | None = None, reply_markup: dict | None = None) -> str:
        payload: dict = {"chat_id": chat_id, "text": text, "disable_web_page_preview": True}
        if reply_to is not None:
            payload["reply_to_message_id"] = _as_message_id(reply_to, "reply_to")
            payload["allow_sending_without_reply"] = True
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        result = self._call("sendMessage", payload)
        if not isinstance(result, dict) or "message_id" not in result:
            raise TelegramError("sendMessage: answer without message_id")
        return str(result["message_id"])

    def edit(self, chat_id: str, message_id: str, text: str, reply_markup: dict | None = None) -> None:
        message_id = _as_message_id(message_id, "message_id")
        payload: dict = {
            "chat_id": chat_id, "message_id": message_id, "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            self._call("editMessageText", payload)
        except TelegramRetryAfter:
            raise
        except TelegramError as exc:
            if "message is not modified" in str(exc):
                return
            raise

    def get_updates(self, offset: int | None = None, timeout: int = 2) -> list[dict]:
        """Outbound long-polling for Inline Keyboard button presses & /ack /close commands."""
        payload: dict = {
            "timeout": int(timeout),
            "allowed_updates": ["callback_query", "message"],
        }
        if offset is not None:
            payload["offset"] = int(offset)
        result = self._call("getUpdates", payload, timeout=max(self.timeout, float(timeout) + 5.0))
        return list(result) if isinstance(result, list) else []

    def answer_callback(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> None:
        if not callback_query_id:
            return
        self._call("answerCallbackQuery", {
            "callback_query_id": str(callback_query_id),
            "text": text[:190],
            "show_alert": bool(show_alert),
        })


class LogOnlyTelegram:
    """Stand-in when no bot token is configured: logs instead of sending."""

    real = False
    supports_markup = True

    def __init__(self):
        self._next = 0
        self._lock = threading.Lock()

    def send(self, chat_id, text, reply_to=None, reply_markup=None) -> str:
        with self._lock:
            self._next += 1
            message_id = f"local-{self._next}"
        log.info("telegram (not configured) send message_id=%s chars=%d", message_id, len(text))
        return message_id

    def edit(self, chat_id, message_id, text, reply_markup=None) -> None:
        log.info("telegram (not configured) edit message_id=%s chars=%d", message_id, len(text))


# ---------------------------------------------------------------------------
# Rate limiting


class TokenBucket:
    """Rate limiter of one ``chat_id``: 1 message/s and 20 messages/min.

    The per-second bucket holds a single token refilled every second. The
    per-minute limit is kept over a rolling 60 s window, so no burst ever puts
    more than 20 calls in any minute. ``reserve`` hands out the next free
    slot and returns how long the caller must wait for it; ``block_until``
    pushes every slot past a 429 ``retry_after``.
    """

    def __init__(self, clock, per_second: int = 1, per_minute: int = 20):
        self.clock = clock
        self.spacing = 1.0 / per_second
        self.per_minute = per_minute
        self._slots: deque = deque()
        self._blocked_until = float("-inf")
        self._lock = threading.Lock()

    def reserve(self) -> float:
        with self._lock:
            now = self.clock.now()
            slot = max(now, self._blocked_until)
            if self._slots:
                slot = max(slot, self._slots[-1] + self.spacing)
            if len(self._slots) >= self.per_minute:
                slot = max(slot, self._slots[-self.per_minute] + 60.0)
            self._slots.append(slot)
            while self._slots and self._slots[0] <= slot - 60.0:
                self._slots.popleft()
            return slot - now

    def wait(self) -> None:
        self.clock.sleep(self.reserve())

    def block_until(self, when: float) -> None:
        with self._lock:
            self._blocked_until = max(self._blocked_until, when)


class RateLimitedTelegram:
    """Wraps a Telegram client with one TokenBucket per chat_id and 429 retries."""

    def __init__(self, client, clock, max_attempts: int = MAX_ATTEMPTS):
        self.client = client
        self.clock = clock
        self.max_attempts = max_attempts
        self._buckets: dict[str, TokenBucket] = {}
        self._lock = threading.Lock()
        self.retries_after_429 = 0

    @property
    def real(self) -> bool:
        """False while only logging (no bot token): ``local-N`` ids are then expected."""
        return getattr(self.client, "real", True)

    @property
    def supports_markup(self) -> bool:
        return bool(getattr(self.client, "supports_markup", False))

    def bucket(self, chat_id: str) -> TokenBucket:
        with self._lock:
            if chat_id not in self._buckets:
                self._buckets[chat_id] = TokenBucket(self.clock)
            return self._buckets[chat_id]

    def _with_limit(self, chat_id, call):
        bucket = self.bucket(chat_id)
        for attempt in range(1, self.max_attempts + 1):
            bucket.wait()
            try:
                return call()
            except TelegramRetryAfter as exc:
                self.retries_after_429 += 1
                bucket.block_until(self.clock.now() + exc.retry_after)
                log.warning("telegram 429 chat=%s, waiting retry_after=%ss (attempt %d)",
                            chat_id, exc.retry_after, attempt)
                if attempt == self.max_attempts:
                    raise

    def send(self, chat_id, text, reply_to=None, reply_markup=None) -> str:
        if reply_markup is not None and self.supports_markup:
            return self._with_limit(chat_id, lambda: self.client.send(chat_id, text, reply_to, reply_markup=reply_markup))
        return self._with_limit(chat_id, lambda: self.client.send(chat_id, text, reply_to))

    def edit(self, chat_id, message_id, text, reply_markup=None) -> None:
        if reply_markup is not None and self.supports_markup:
            self._with_limit(chat_id, lambda: self.client.edit(chat_id, message_id, text, reply_markup=reply_markup))
            return
        self._with_limit(chat_id, lambda: self.client.edit(chat_id, message_id, text))

    def get_updates(self, offset: int | None = None, timeout: int = 2) -> list[dict]:
        fn = getattr(self.client, "get_updates", None)
        return fn(offset=offset, timeout=timeout) if fn is not None else []

    def answer_callback(self, callback_query_id: str, text: str = "", show_alert: bool = False) -> None:
        fn = getattr(self.client, "answer_callback", None)
        if fn is not None:
            fn(callback_query_id, text=text, show_alert=show_alert)


# ---------------------------------------------------------------------------
# Cards


def text_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _names(items) -> str:
    return ", ".join(items) if items else "—"


SIMULATED_SUFFIX = " (mô phỏng)"


def _labeler(card: dict):
    """CLN-06: node names of simulated DAG nodes get the suffix " (mô phỏng)"."""
    simulated = set(card.get("simulated") or ())
    return lambda name: f"{name}{SIMULATED_SUFFIX}" if name in simulated else name


VN_TZ = timezone(timedelta(hours=7))


def _format_vn_time(iso_str: str | None) -> str:
    if not iso_str or iso_str == "?":
        return "?"
    try:
        return datetime.fromtimestamp(parse_time(iso_str), tz=VN_TZ).strftime("%d/%m %H:%M:%S (+07)")
    except (TypeError, ValueError, OSError):
        return str(iso_str)


# ---------------------------------------------------------------------------
# LOG-04: "Log" link to the central Logs dashboard (Grafana uid moni-logs)

LOG_DASHBOARD = "/d/moni-logs/logs"
LOG_LOOKBACK_S = 300                        # open the window 5 min before t0
# DAG node -> Loki label. Host nodes filter by host; the tunnel has no logs of
# its own, so it opens the EC2 side; workload-db's container is "postgres".
LOG_HOST_NODES = {"workload-vm2": "workload-vm2", "cloud-workload": "cloud-workload",
                  "monitoring-vm1": "monitoring-vm1", "vpn-tunnel": "cloud-workload"}
# L10: Caddy is a systemd unit (journald on cloud-workload, no container), so a card
# rooted at cloud-ingress links to the EC2 host logs.
LOG_HOST_NODES["cloud-ingress"] = "cloud-workload"
# L62: VM1 losing its way out is read in VM1's own logs.
LOG_HOST_NODES["vm1-uplink"] = "monitoring-vm1"
LOG_SERVICE_OF = {"workload-db": "postgres", "gpu-0": "gpu-sim"}


def log_link(card: dict, grafana_url: str | None = None) -> str | None:
    """Grafana link to the logs of the card's root and impacted services.

    None when GRAFANA_URL is unset, the root is an unmapped alert, or t0 is unknown.
    """
    base = (os.environ.get("GRAFANA_URL", "") if grafana_url is None else grafana_url).strip().rstrip("/")
    root = str(card.get("root_cause") or "")
    if not base or not root or root.startswith("alert:"):
        return None
    try:
        start_ms = int((parse_time(card["t0"]) - LOG_LOOKBACK_S) * 1000)
    except (KeyError, TypeError, ValueError):
        return None
    if card.get("kind") == "anomaly":
        root = root.split(":", 1)[-1]
    if root in LOG_HOST_NODES:
        params = [("var-host", LOG_HOST_NODES[root])]
    else:
        services = []
        for node in [root, *((card.get("blast_radius") or {}).get("impacted") or [])]:
            if node in LOG_HOST_NODES:
                continue
            name = LOG_SERVICE_OF.get(node, node)
            if name not in services:
                services.append(name)
        params = [("var-service", s) for s in services]
    params += [("from", str(start_ms)), ("to", "now")]
    return f"{base}{LOG_DASHBOARD}?{urllib.parse.urlencode(params)}"


def _format_clock(iso_str: str | None) -> str:
    """HH:MM:SS in Vietnam time (ENG-07 card lines)."""
    text = _format_vn_time(iso_str)
    parts = text.split()
    return parts[1] if len(parts) > 1 else text


def _minutes_between(start: str | None, end: str | None) -> str:
    try:
        return f"{max(0.0, parse_time(end) - parse_time(start)) / 60:.0f}"
    except (TypeError, ValueError):
        return "?"


def _label_signal(label, name: str) -> str:
    """alert@node with the node shown through the card's labeler."""
    alert, sep, node = name.partition("@")
    return f"{alert}@{label(node)}" if sep else name


def noc_stage_of(card: dict) -> str:
    """NOC-01: 5-state operational lifecycle orthogonal to telemetry status."""
    if card.get("op_closed_at"):
        return "CLOSED"
    resolved = card.get("status") == "resolved"
    if card.get("acked_at"):
        return "INVESTIGATING" if resolved else "ACKNOWLEDGED"
    return "UNACKED_RECOVERED" if resolved else "DETECTED"


def card_reply_markup(card: dict) -> dict | None:
    """Inline Keyboard buttons on Telegram incident cards for 1-click NOC ACK & CLOSE."""
    inc_id = card.get("incident_id")
    if inc_id is None:
        return None
    if card.get("op_closed_at"):
        return {"inline_keyboard": []}
    resolved = card.get("status") == "resolved"
    recovering = bool(card.get("recovering_since"))
    acked = bool(card.get("acked_at"))
    buttons: list[dict] = []
    if not acked:
        buttons.append({"text": "👁 Nhận xử lý (ACK)", "callback_data": f"ack:{inc_id}"})
    if resolved or recovering:
        buttons.append({"text": "🔒 Đóng ca (CLOSE)", "callback_data": f"close:{inc_id}"})
    elif acked:
        buttons.append({"text": "⏳ Chờ hết lỗi để Đóng ca", "callback_data": f"close:{inc_id}"})
    return {"inline_keyboard": [buttons]} if buttons else {"inline_keyboard": []}


def _noc_lines(card: dict) -> list[str]:
    """Render NOC accountability lines once acknowledged/closed, or warn on unacked auto-recovery."""
    lines: list[str] = []
    stage = noc_stage_of(card)
    if stage == "CLOSED":
        who = card.get("op_closed_by") or card.get("acked_by") or "operator"
        ack_part = ""
        if card.get("acked_by") and card.get("acked_at"):
            ack_part = f" (nhận: {card['acked_by']} {_format_clock(card.get('acked_at'))})"
        lines.append(f"• Trực ca NOC: [CLOSED] đã đóng ca bởi {who} lúc {_format_clock(card.get('op_closed_at'))}{ack_part}")
    elif stage == "INVESTIGATING":
        who = card.get("acked_by") or "operator"
        lines.append(
            f"• Trực ca NOC: [INVESTIGATING] {who} đã nhận lúc {_format_clock(card.get('acked_at'))}"
            " · tín hiệu đã hồi phục, chờ bấm Đóng ca (CLOSE)"
        )
    elif stage == "ACKNOWLEDGED":
        who = card.get("acked_by") or "operator"
        lines.append(f"• Trực ca NOC: [ACKNOWLEDGED] {who} đang xử lý (nhận lúc {_format_clock(card.get('acked_at'))})")
    elif stage == "UNACKED_RECOVERED" and card.get("show_noc_warning"):
        lines.append("• Trực ca NOC: [UNACKED_RECOVERED] ⚠️ Tín hiệu tự hồi phục khi CHƯA AI NHẬN CA — cần kiểm tra RCA & Đóng ca!")
    if card.get("op_note"):
        lines.append(f"• Ghi chú RCA: {card['op_note']}")
    return lines


def render_card(card: dict) -> str:
    """Plain text of an incident card (compact SRE layout, no empty-row noise)."""
    severity = (card.get("severity") or "warning").lower()
    if card.get("kind") == "anomaly":
        return _render_anomaly(card, severity)
    label = _labeler(card)
    root = label(card["root_cause"])
    resolved = card.get("status") == "resolved"
    recovering = not resolved and bool(card.get("recovering_since"))
    if resolved:
        head = f"✅ [RESOLVED] Sự cố #{card['incident_id']} — gốc: {root}"
    elif recovering:
        head = f"🟢 [RECOVERING] Sự cố #{card['incident_id']} — gốc: {root}"
    else:
        icon = "🔴" if severity == "critical" else "🟠"
        head = f"{icon} [{severity.upper()}] Sự cố #{card['incident_id']} — gốc: {root}"
    if card.get("flapping"):
        head += " [FLAPPING]"

    lines = [head]
    if str(card.get("root_cause", "")).startswith("alert:"):
        # Root alert:<fp> = the alert maps to no DAG node: no blast radius can be trusted.
        lines.append("• Không khớp topology: nhãn service/host của cảnh báo không có trong DAG "
                     "(kiểm tra rule hoặc inventory)")
    radius = card.get("blast_radius") or {}
    impacted = [label(n) for n in radius.get("impacted") or []]
    degraded = [label(n) for n in radius.get("degraded") or []]
    unknown = [label(n) for n in radius.get("unknown") or []]

    if impacted:
        lines.append(f"• IMPACTED: {', '.join(impacted)}")
    if degraded:
        lines.append(f"• DEGRADED: {', '.join(degraded)}")
    if unknown:
        lines.append(f"• UNKNOWN: {', '.join(unknown)}")

    if card.get("evidence_note"):
        lines.append(f"• Bằng chứng: {card['evidence_note']}")  # L32 · E1
    precursors = card.get("precursors") or []
    if precursors:
        # L34 · E3: shown as an earlier sign on the same branch, never as the cause.
        shown = []
        for item in precursors[:4]:
            name, _, since = str(item).partition(" ")
            shown.append(f"{_label_signal(label, name)} (từ {_format_clock(since)})" if since else name)
        lines.append(f"• Dấu hiệu từ trước: {', '.join(shown)}")
    alerts = card.get("alerts") or []
    if alerts:
        shown = alerts[:6]
        more = f" (+{len(alerts) - len(shown)})" if len(alerts) > len(shown) else ""
        lines.append(f"• Tín hiệu: {', '.join(shown)}{more}")

    if recovering:
        consequences = card.get("consequences") or []
        lines.append(f"• Đang hồi phục từ {_format_clock(card.get('recovering_since'))} · gốc đã ổn sau "
                     f"{_minutes_between(card.get('t0'), card.get('recovering_since'))} phút · còn "
                     f"{len(consequences)} cảnh báo hệ quả: {', '.join(consequences) or '-'}")
    elif resolved:
        if card.get("closed_at"):
            lines.append(f"• Đã đóng {_format_clock(card.get('closed_at'))}")
        if card.get("close_note"):
            lines.append(f"• Ghi chú: {card['close_note']}")
        if card.get("residual"):
            lines.append("• Hệ quả còn đang tự hết (không mở thẻ mới): " + ", ".join(card["residual"]))
    elif not resolved:
        if card.get("root_locked") and card.get("impact_locked"):
            state_txt = "gốc đã chốt · ảnh hưởng đã chốt"
        elif card.get("root_locked"):
            state_txt = "gốc đã chốt · đang theo dõi ảnh hưởng"
        else:
            state_txt = "đang xác nhận gốc & vùng ảnh hưởng"
        if card.get("stabilized_by_timeout"):
            state_txt += " (hết giờ chờ)"
        lines.append(f"• Trạng thái: {state_txt}")

    lines.extend(_noc_lines(card))
    lines.append(f"• Bắt đầu: {_format_vn_time(card.get('t0'))} · DAG {card.get('dag_version', '?')}")
    link = log_link(card)
    if link:
        lines.append(f"• Log: {link}")
    return "\n".join(lines)


def _render_anomaly(card: dict, severity: str) -> str:
    """Card of an anomaly that is not part of any outage: no blast radius."""
    node = _labeler(card)(card["root_cause"].split(":", 1)[-1])
    if card.get("status") == "resolved":
        head = f"✅ [RESOLVED] Bất thường #{card['incident_id']} — tại: {node}"
    else:
        icon = "🟠" if severity == "critical" else "🟡"
        head = f"{icon} [ANOMALY] Bất thường #{card['incident_id']} — tại: {node}"
    if card.get("flapping"):
        head += " [FLAPPING]"
    lines = [head, "• Phạm vi: Bất thường đơn lẻ (không lan truyền theo sơ đồ phụ thuộc)"]
    if card.get("evidence_note"):
        lines.append(f"• Bằng chứng: {card['evidence_note']}")  # L32 · E1: lost observation, host alive
    alerts = card.get("alerts") or []
    if alerts:
        shown = alerts[:6]
        more = f" (+{len(alerts) - len(shown)})" if len(alerts) > len(shown) else ""
        lines.append(f"• Tín hiệu: {', '.join(shown)}{more}")
    if card.get("flaps"):
        # L60: the same signal came back on this node; the card was reopened, not re-sent.
        lines.append(f"• Chập chờn: mở lại {card['flaps']} lần trong 30 phút sau khi đóng (sửa thẻ, không reo)")
    if card.get("status") == "resolved" and card.get("close_note"):
        lines.append(f"• Ghi chú: {card['close_note']}")
    lines.extend(_noc_lines(card))
    lines.append(f"• Bắt đầu: {_format_vn_time(card.get('t0'))} · DAG {card.get('dag_version', '?')}")
    link = log_link(card)
    if link:
        lines.append(f"• Log: {link}")
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Notifier


class NotifierStoreError(Exception):
    """The database failed inside the Notifier. ``message_id`` is set when the
    card had already reached Telegram."""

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
    cards: dict = field(default_factory=dict)      # incident_id -> Card
    pending: dict = field(default_factory=dict)    # incident_id -> PendingEdit
    sent: int = 0
    edits: int = 0
    replies: int = 0

    def __post_init__(self):
        self._lock = threading.RLock()
        self._inflight_new: dict[int, tuple[str, str]] = {}
        self._markups: dict[int, dict | None] = {}
        self._send_log: deque = deque(maxlen=SEND_LOG_MAX)
        self._backoff: dict = {}  # incident_id -> (retry_at, last_delay), L2
        self._meta: dict = {}  # incident_id -> (root_cause, root_locked), L31 · E0 ledger

    # -- C1: notification_log ----------------------------------------------------

    def _remember(self, incident_id, root, root_locked) -> None:
        """L31 · E0: the root the card shows now, for the ledger of the next call."""
        if root is not None:
            with self._lock:
                self._meta[incident_id] = (root, None if root_locked is None else bool(root_locked))

    def _tg(self, action: str, incident_id, text: str, call, kind: str = "card", severity=None):
        """Run one Telegram call and remember its outcome for ``notification_log``.

        L2: after a permanent refusal (400/401/403) the incident waits 5, 10, 20 ...
        up to 300 s before the next call; after a 429 it waits ``retry_after``. A
        success clears the wait. Calls inside the wait raise TelegramBackoff."""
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
            ring = kind in ("card", "reply")  # Telegram does not ring on editMessageText
            self._send_log.append((incident_id, channel, action, ok, error,
                                   _stamp(self.clock), text_hash(text),
                                   kind, ring, root, locked, severity, text))

    def save_send_log(self, conn) -> None:
        """Write remembered calls. A database error is only logged: it must never
        stop a card from being sent, and the rows are kept for the next try."""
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
        # ENG-04: the severity comes back from the database, so a restart does
        # not mistake an unchanged critical incident for a rise from warning.
        card = Card(message_id=row["message_id"], sent_hash=row["sent_hash"], severity=row["severity"])
        with self._lock:
            card = self.cards.setdefault(incident_id, card)
        return self._usable(incident_id, card)

    def _usable(self, incident_id, card: Card) -> Card | None:
        """A ``local-N`` card (logged while no token was set) counts as never sent
        once a real Telegram is configured: the caller sends a new card and the
        ``notifications`` row is overwritten."""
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
        """Hydrate cards and pending coalesced edits from ``notifications``."""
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
        """Bring the incident's card in line with ``text``.

        * no card yet: send a new one at once (or append to ``deferred_sends``);
        * card exists, same hash: nothing to do;
        * card exists, new text: queue a coalesced edit.

        Returns what happened: sent, deferred, queued or unchanged.
        """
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
            # A closed incident never rings: its card is only being edited to RESOLVED.
            # L61: the caller rings once itself (an anomaly card that turns into an outage).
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
        """Ringing reply to the incident's card (same path as "tăng lên CRITICAL")."""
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
        """Execute deferred Telegram sendMessage/reply calls outside Engine._lock."""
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
        """Send every coalesced edit that is due. Returns how many were sent.

        Telegram errors keep the edit queued for the next flush. A database
        failure while saving the new hash is only logged: the card in memory
        is right and is saved again on the next successful flush.
        """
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
