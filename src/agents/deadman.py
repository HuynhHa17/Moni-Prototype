"""Dead man's switch for the monitoring core (CLN-03, SEC-04).

Runs on EC2, outside VM1's failure domain. Alertmanager on VM1 POSTs its
always-firing Watchdog to /ping every minute; when no ping arrives for
DEADMAN_SILENCE seconds (180 by default) one Telegram message says the core
went silent, and one more when pings come back. Standard library only.
"""

import hmac
import http.server
import json
import os
import threading
import time
import urllib.parse
import urllib.request

MAX_BODY_BYTES = 4096
SILENCE = float(os.environ.get("DEADMAN_SILENCE", "180"))
TOKEN = open(os.environ["DEADMAN_TOKEN_FILE"], encoding="utf-8").read().strip()
BOT = open(os.environ["TELEGRAM_BOT_TOKEN_FILE"], encoding="utf-8").read().strip()
CHAT = os.environ["TELEGRAM_CHAT_ID"]
PROBE_URL = os.environ.get("DEADMAN_PROBE_URL", "").strip()
DOWN_TEXT = "🔴 Lõi giám sát im lặng: không nhận được Watchdog từ VM1 quá {:.0f} giây."
DOWN_VM1_ONLY_TEXT = "🔴 Chỉ riêng VM1 giám sát im lặng quá {:.0f} giây (VM2 vẫn phản hồi qua Tailscale)."
DOWN_LAB_TEXT = "🔴 Cả phòng lab On-Prem im lặng quá {:.0f} giây (VM1 mất nhịp và VM2 không phản hồi)."
UP_TEXT = "🟢 Lõi giám sát đã có nhịp trở lại."

state = {"last": time.time(), "silent": False}
lock = threading.Lock()


def probe_vm2(url: str = PROBE_URL) -> bool | None:
    """Optional reverse probe over Tailscale when VM1 goes silent."""
    if not url:
        return None
    try:
        with urllib.request.urlopen(url, timeout=3) as resp:
            return 200 <= resp.status < 400
    except OSError:
        return False


def telegram(text):
    body = urllib.parse.urlencode({"chat_id": CHAT, "text": text}).encode()
    try:
        urllib.request.urlopen(f"https://api.telegram.org/bot{BOT}/sendMessage", body, timeout=10)
    except OSError as exc:
        print(f"telegram failed: {exc}", flush=True)


def check(now, prober=probe_vm2):
    """Return the message to send, if the silent/alive state just changed."""
    with lock:
        if not state["silent"] and now - state["last"] > SILENCE:
            state["silent"] = True
        else:
            return None
    vm2_alive = prober()
    if vm2_alive is True:
        return DOWN_VM1_ONLY_TEXT.format(SILENCE)
    if vm2_alive is False:
        return DOWN_LAB_TEXT.format(SILENCE)
    return DOWN_TEXT.format(SILENCE)


def ping(now):
    with lock:
        state["last"] = now
        if state["silent"]:
            state["silent"] = False
            return UP_TEXT
    return None


class Handler(http.server.BaseHTTPRequestHandler):
    timeout = 10

    def do_POST(self):
        # SEC-04: verify path and Bearer token BEFORE reading any request body,
        # and bound body reads to MAX_BODY_BYTES (4 KiB) to prevent OOM DoS.
        if self.path != "/ping":
            self.close_connection = True
            return self._reply(404)
        if not hmac.compare_digest(self.headers.get("Authorization", ""), f"Bearer {TOKEN}"):
            self.close_connection = True
            return self._reply(401)
        if self.headers.get("Transfer-Encoding") is not None:
            self.close_connection = True
            return self._reply(413)
        raw_len = self.headers.get("Content-Length")
        try:
            length = int(raw_len) if raw_len is not None else 0
        except ValueError:
            self.close_connection = True
            return self._reply(400)
        if length < 0:
            self.close_connection = True
            return self._reply(400)
        if length > MAX_BODY_BYTES:
            self.close_connection = True
            return self._reply(413)
        if length > 0:
            self.rfile.read(length)
        message = ping(time.time())
        if message:
            telegram(message)
        self._reply(200)

    def do_GET(self):
        with lock:
            body = {"silent": state["silent"], "since_last_ping": round(time.time() - state["last"], 1)}
        self._reply(200 if self.path == "/healthz" else 404, json.dumps(body).encode())

    def _reply(self, code, body=b""):
        self.send_response(code)
        self.send_header("Content-Length", str(len(body)))
        if self.close_connection:
            self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, fmt, *args):
        return


def watch():
    while True:
        message = check(time.time())
        if message:
            telegram(message)
        time.sleep(10)


if __name__ == "__main__":
    threading.Thread(target=watch, daemon=True).start()
    addr = (os.environ.get("DEADMAN_LISTEN", "127.0.0.1"), int(os.environ.get("DEADMAN_PORT", "9097")))
    http.server.ThreadingHTTPServer(addr, Handler).serve_forever()
