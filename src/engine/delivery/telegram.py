"""Telegram Bot HTTP API Transport & Per-Chat TokenBucket Rate Limiter.

Handles low-level ``sendMessage``, ``editMessageText``, ``getUpdates``, and ``answerCallbackQuery``
calls, typed failure classification (429 Retry-After, supergroup migration, transient network errors),
and per-chat rate limiting (1 msg/s, 20 msg/min).
"""

from __future__ import annotations

from collections import deque
import json
import logging
import threading
import urllib.error
import urllib.request

log = logging.getLogger("notifier")

MAX_ATTEMPTS = 5
PERMANENT_CODES = frozenset({400, 401, 403})
BACKOFF_START = 5.0
BACKOFF_MAX = 300.0


class TelegramError(Exception):
    """Telegram refused a call for a reason other than rate limiting."""

    reason = "other"

    def __init__(self, message: str = "", code: int | None = None):
        super().__init__(message)
        self.code = code


class TelegramNetworkError(TelegramError):
    """L15: no answer from Telegram (timeout, DNS, connection refused)."""

    reason = "network"


class TelegramBackoff(TelegramError):
    """L2: the call was skipped while the incident is backing off after a refusal."""

    reason = None


class TelegramRetryAfter(TelegramError):
    reason = "rate_limited"

    def __init__(self, retry_after: float, description: str = ""):
        super().__init__(description or f"429 retry after {retry_after}s", code=429)
        self.retry_after = float(retry_after)


class TelegramChatMigrated(TelegramError):
    """L1: the group became a supergroup; Telegram names the new chat ID."""

    reason = "chat_migrated"

    def __init__(self, new_chat_id, description: str = ""):
        super().__init__(f"chat ID đã đổi thành {new_chat_id}, cập nhật TELEGRAM_CHAT_ID ({description})", code=400)
        self.new_chat_id = new_chat_id


def is_telegram_id(message_id) -> bool:
    """True for a real Telegram message_id (an integer), False for ``local-N``."""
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


class TokenBucket:
    """Rate limiter of one ``chat_id``: 1 message/s and 20 messages/min."""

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
