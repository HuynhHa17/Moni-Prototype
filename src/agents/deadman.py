"""Dead man's switch for the monitoring core (CLN-03, SEC-04, MON-03).

Runs on EC2, outside VM1's failure domain. Alertmanager on VM1 POSTs its
always-firing Watchdog to /ping every minute over two paths (L11): the public
one through Caddy (DEADMAN_LISTEN, 127.0.0.1) and Tailscale (DEADMAN_LISTEN_TS,
the EC2 Tailscale IP, same port and token). Only when neither path has had a
ping for DEADMAN_SILENCE seconds (180 by default) does one Telegram message say
the core went silent, and one more when pings come back. One path alone going
stale sends one warning per change of state (Caddy or Internet down is not
the lab going silent). Optionally sends a zero-body
HEAD heartbeat every 60 s to an external check (`hb-b` URL read from a 0600
credential file). Standard library only.
"""

import hmac
import http.server
import json
import os
import re
import socket
import threading
import time
import urllib.parse
import urllib.request

def _read_secret_file(file_path: str) -> str:
    with open(file_path, encoding="utf-8") as fh:
        return fh.read().strip()


MAX_BODY_BYTES = 16384
SILENCE = float(os.environ.get("DEADMAN_SILENCE", "180"))
TOKEN = _read_secret_file(os.environ["DEADMAN_TOKEN_FILE"])
BOT = _read_secret_file(os.environ["TELEGRAM_BOT_TOKEN_FILE"])
CHAT = os.environ["TELEGRAM_CHAT_ID"]
# L18: "host:port" VM2 already opens over Tailscale (SSH 22). A TCP connect is enough to
# tell "only VM1 silent" from "whole lab silent" and exposes no new port.
PROBE_TCP = os.environ.get("DEADMAN_PROBE_TCP", "").strip()
if os.environ.get("DEADMAN_PROBE_URL", "").strip():
    print("deadman: DEADMAN_PROBE_URL không còn dùng (L18), đặt DEADMAN_PROBE_TCP=<IP Tailscale VM2>:22", flush=True)


def _default_hc_url_file() -> str:
    """systemd LoadCredential= puts the file in $CREDENTIALS_DIRECTORY/<name>, whatever the unit is called."""
    cred_dir = os.environ.get("CREDENTIALS_DIRECTORY", "").strip()
    return os.path.join(cred_dir, "hb-b") if cred_dir else ""


HC_URL_FILE = os.environ.get("DEADMAN_HC_URL_FILE", "").strip() or _default_hc_url_file()
HC_INTERVAL = float(os.environ.get("DEADMAN_HC_INTERVAL", "60"))

DOWN_TEXT = "🔴 Lõi giám sát im lặng: không nhận được Watchdog từ VM1 quá {:.0f} giây."
DOWN_VM1_ONLY_TEXT = "🔴 Chỉ riêng VM1 giám sát im lặng quá {:.0f} giây (VM2 vẫn phản hồi qua Tailscale)."
DOWN_LAB_TEXT = "🔴 Cả phòng lab On-Prem im lặng quá {:.0f} giây (VM1 mất nhịp và VM2 không phản hồi)."
UP_TEXT = "🟢 Lõi giám sát đã có nhịp trở lại."
PATH_NAMES = {"public": "public (Caddy/Internet)", "tailscale": "Tailscale"}
PATH_STALE_TEXT = "⚠️ Deadman: không nhận nhịp qua đường {} > {:.0f}s, đường {} vẫn có."
PATH_BACK_TEXT = "🟢 Deadman: đường {} đã có nhịp trở lại."

TS_LISTEN = os.environ.get("DEADMAN_LISTEN_TS", "").strip()
TS_ENABLED = bool(TS_LISTEN)

_now = time.time()
state = {"last_ping_public": _now, "last_ping_tailscale": _now, "silent": False, "path_stale": set()}
lock = threading.Lock()

_CURL_URL_RE = re.compile(r'^\s*url\s*=\s*"?([^"\s]+)"?\s*$', re.IGNORECASE)


def load_secret_url(file_path: str) -> str:
    """Read ping URL from a 0600 file (supports bare URL or `url = "..."` curl -K format)."""
    if not file_path or not os.path.isfile(file_path):
        return ""
    with open(file_path, encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    for raw in lines:
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _CURL_URL_RE.match(line)
        if m:
            return m.group(1).strip()
        return line
    return ""


def ping_external_heartbeat(url: str, opener=urllib.request.urlopen) -> bool:
    """MON-03: send zero-body HEAD request to external check (`hb-b`) with no internal labels."""
    if not url:
        return False
    req = urllib.request.Request(url, data=None, method="HEAD", headers={"User-Agent": "hb-b/1.0"})
    try:
        with opener(req, timeout=10) as resp:
            return 200 <= int(resp.status) < 400
    except OSError as exc:
        print(f"external heartbeat failed: {type(exc).__name__}", flush=True)
        return False


def probe_vm2(addr: str = PROBE_TCP) -> bool | None:
    """Optional reverse probe over Tailscale when VM1 goes silent: TCP connect to host:port.

    True = VM2 answers, False = no answer, None = no (valid) address configured."""
    host, sep, port = addr.rpartition(":")
    if not sep or not host or not port.isdigit() or "/" in addr:
        if addr:
            print(f"deadman: DEADMAN_PROBE_TCP không hợp lệ: {addr!r} (cần host:port)", flush=True)
        return None
    try:
        with socket.create_connection((host, int(port)), timeout=3):
            return True
    except OSError:
        return False


def telegram(text):
    body = urllib.parse.urlencode({"chat_id": CHAT, "text": text}).encode()
    try:
        urllib.request.urlopen(f"https://api.telegram.org/bot{BOT}/sendMessage", body, timeout=10)
    except OSError as exc:
        # The bot token is part of the URL: log only the error type and HTTP code (LOG-06).
        print(f"telegram failed: {type(exc).__name__} {getattr(exc, 'code', '')}".rstrip(), flush=True)


def _paths():
    return ("public", "tailscale") if TS_ENABLED else ("public",)


def check(now, prober=probe_vm2):
    """Return the message to send, if the silent/alive state just changed."""
    with lock:
        stale = {p for p in _paths() if now - state[f"last_ping_{p}"] > SILENCE}
        if stale != set(_paths()):
            # At least one path still has pings: the lab is not silent.
            return _path_change(stale)
        state["path_stale"] = set()
        if state["silent"]:
            return None
        state["silent"] = True
    vm2_alive = prober()
    if vm2_alive is True:
        return DOWN_VM1_ONLY_TEXT.format(SILENCE)
    if vm2_alive is False:
        return DOWN_LAB_TEXT.format(SILENCE)
    return DOWN_TEXT.format(SILENCE)


def _path_change(stale):
    """One message when exactly one path goes stale or comes back (caller holds lock)."""
    before = state["path_stale"]
    state["path_stale"] = set(stale)
    if state["silent"]:
        return None
    went = sorted(stale - before)
    if went:
        other = next(p for p in _paths() if p != went[0])
        return PATH_STALE_TEXT.format(PATH_NAMES[went[0]], SILENCE, PATH_NAMES[other])
    back = sorted(before - stale)
    if back:
        return PATH_BACK_TEXT.format(PATH_NAMES[back[0]])
    return None


def ping(now, channel="public"):
    with lock:
        state[f"last_ping_{channel}"] = now
        if state["silent"]:
            state["silent"] = False
            state["path_stale"] = {p for p in _paths() if p != channel}
            return UP_TEXT
    return None


class Handler(http.server.BaseHTTPRequestHandler):
    timeout = 10
    channel = "public"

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
        message = ping(time.time(), self.channel)
        if message:
            telegram(message)
        self._reply(200)

    def do_GET(self):
        with lock:
            now = time.time()
            body = {"silent": state["silent"],
                    "since_last_ping": {p: round(now - state[f"last_ping_{p}"], 1) for p in _paths()}}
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


def make_handler(channel):
    """Handler for one listener; the channel says which path the ping came over."""
    return type(f"Handler_{channel}", (Handler,), {"channel": channel})


def watch():
    while True:
        message = check(time.time())
        if message:
            telegram(message)
        time.sleep(10)


def heartbeat_loop():
    warned = False
    while True:
        url = load_secret_url(HC_URL_FILE)
        if url:
            ping_external_heartbeat(url)
            warned = False
        elif not warned:
            print(f"external heartbeat: no hb-b URL in {HC_URL_FILE}, skipping", flush=True)
            warned = True
        time.sleep(max(15.0, HC_INTERVAL))


if __name__ == "__main__":
    threading.Thread(target=watch, daemon=True).start()
    if HC_URL_FILE:
        threading.Thread(target=heartbeat_loop, daemon=True).start()
    else:
        print("external heartbeat: disabled (no hb-b credential loaded)", flush=True)
    port = int(os.environ.get("DEADMAN_PORT", "9097"))
    if TS_ENABLED:
        ts_server = http.server.ThreadingHTTPServer((TS_LISTEN, port), make_handler("tailscale"))
        threading.Thread(target=ts_server.serve_forever, daemon=True).start()
    else:
        print("deadman: DEADMAN_LISTEN_TS not set, only the public path is watched", flush=True)
    addr = (os.environ.get("DEADMAN_LISTEN", "127.0.0.1"), port)
    http.server.ThreadingHTTPServer(addr, make_handler("public")).serve_forever()
