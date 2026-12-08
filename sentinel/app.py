"""Cloud Sentinel: the out-of-domain watcher of spec v12 (section 2), task CLD-02.

It runs on the cloud VM, outside the failure domain of the lab, and answers
one question: is the monitoring stack on VM1 alive, and if not, what broke?

Inputs (5 bits):
  am-tailscale, am-public, engine-tailscale, engine-public
      Watchdog heartbeats. Alertmanager posts ``stage=am`` itself, the
      Engine forwards ``stage=engine``; each goes out on both network paths.
      A path is lost (bit 0) after HEARTBEAT_TIMEOUT seconds without a beat.
  vm2
      Sentinel's own probe of VM2 over the VPN.

The 9-row decision table is evaluated top-down, first match wins. Row 4
("Engine dead, AM alive") must hold for ROW4_HOLD seconds before it fires so
it does not duplicate EngineDown, which Alertmanager already sends through
telegram-direct.

The two network paths are two listeners. The path of a heartbeat is the
listener that received it, never the ``?path=`` query parameter, so a caller
on the public Internet cannot claim to be on the VPN to skip the token.

Python standard library only.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable

log = logging.getLogger("sentinel")

HEARTBEAT_TIMEOUT = 180.0   # seconds without a beat before a path counts as lost
ROW4_HOLD = 300.0           # row 4 must persist this long before it fires
PROBE_TIMEOUT = 90.0        # VM2 counts as dead after this long without a good probe
MAX_BODY = 1 << 20

PATHS = ("tailscale", "public")
STAGES = ("am", "engine")
BITS = ("am-tailscale", "am-public", "engine-tailscale", "engine-public", "vm2")

OK_ROWS = {1, 2}
ROWS = {
    1: ("none", "Mọi thứ bình thường"),
    2: ("none", "VM1 khỏe, VM2 chết: VM1 đã tự báo, Sentinel không báo trùng"),
    3: ("warning", "HeartbeatPathMismatch: Alertmanager không gửi được nhịp tim tới Sentinel "
                   "trong khi Engine gửi được trên cùng đường (sai token hoặc cấu hình receiver sentinel)"),
    4: ("warning", "Engine bị treo/chết nhưng Alertmanager vẫn sống"),
    5: ("warning", "Đứt hầm VPN (Tailscale): VM1 vẫn sống qua Internet"),
    6: ("warning", "Lỗi đường public / tường lửa (security group) hoặc IP nhà vừa đổi"),
    7: ("critical", "Chỉ riêng máy giám sát VM1 chết (VM2 và mạng lab vẫn sống)"),
    8: ("critical", "Sập cả phòng lab On-Prem (mất điện hoặc đứt Internet)"),
    9: ("warning", "SentinelUnclassified: tổ hợp tín hiệu không nằm trong bảng"),
}


def code_of(bits: dict[str, bool]) -> str:
    """5-bit code in BITS order, 1 = alive. Example: '11110'."""
    return "".join("1" if bits[name] else "0" for name in BITS)


def classify(bits: dict[str, bool]) -> int:
    """Row of the decision table (spec v12, section 2), first match wins."""
    at, ap = bits["am-tailscale"], bits["am-public"]
    et, ep = bits["engine-tailscale"], bits["engine-public"]
    vm2 = bits["vm2"]
    if at and ap and et and ep:
        return 1 if vm2 else 2
    if (not at and et) or (not ap and ep):
        return 3
    if at and ap and not et and not ep:
        return 4
    if not at and ap and not et and ep:
        return 5
    if at and not ap and et and not ep and vm2:
        return 6
    if not (at or ap or et or ep):
        return 7 if vm2 else 8
    return 9


@dataclass
class Decision:
    row: int
    raw_row: int
    code: str
    level: str
    text: str
    pending: bool = False   # row 4 seen but not held long enough yet


@dataclass
class State:
    """Heartbeat and probe bookkeeping. ``clock`` is injectable for tests."""

    clock: Callable[[], float] = time.time
    timeout: float = HEARTBEAT_TIMEOUT
    row4_hold: float = ROW4_HOLD
    probe_timeout: float = PROBE_TIMEOUT
    last_beat: dict[str, float] = field(default_factory=dict)
    last_probe_ok: float = 0.0
    row4_since: float | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)

    def __post_init__(self) -> None:
        # Startup grace: treat every input as seen at start, otherwise a fresh
        # Sentinel would report "whole lab down" before the first beat arrives.
        start = self.clock()
        for stage in STAGES:
            for path in PATHS:
                self.last_beat.setdefault(f"{stage}-{path}", start)
        if not self.last_probe_ok:
            self.last_probe_ok = start

    def beat(self, stage: str, path: str) -> None:
        with self.lock:
            self.last_beat[f"{stage}-{path}"] = self.clock()

    def probe_result(self, ok: bool) -> None:
        if ok:
            with self.lock:
                self.last_probe_ok = self.clock()

    def bits(self) -> dict[str, bool]:
        now = self.clock()
        with self.lock:
            out = {name: now - self.last_beat[name] <= self.timeout
                   for name in BITS if name != "vm2"}
            out["vm2"] = now - self.last_probe_ok <= self.probe_timeout
        return out

    def decide(self) -> Decision:
        bits = self.bits()
        raw = classify(bits)
        now = self.clock()
        row, pending = raw, False
        if raw == 4:
            if self.row4_since is None:
                self.row4_since = now
            if now - self.row4_since < self.row4_hold:
                row, pending = 1, True
        else:
            self.row4_since = None
        level, text = ROWS[row]
        return Decision(row=row, raw_row=raw, code=code_of(bits), level=level,
                        text=text, pending=pending)


class Notifier:
    """Sends to Telegram and Discord at the same time; a failing channel only logs."""

    def __init__(self, telegram_token: str = "", telegram_chat: str = "",
                 discord_url: str = "", opener=None, timeout: float = 5.0):
        self.telegram_token = telegram_token
        self.telegram_chat = telegram_chat
        self.discord_url = discord_url
        self._open = opener or urllib.request.urlopen
        self.timeout = timeout

    def _post(self, url: str, payload: dict) -> None:
        req = urllib.request.Request(url, data=json.dumps(payload).encode(), method="POST")
        req.add_header("Content-Type", "application/json")
        with self._open(req, timeout=self.timeout) as resp:
            resp.read()

    def _telegram(self, text: str) -> None:
        self._post(f"https://api.telegram.org/bot{self.telegram_token}/sendMessage",
                   {"chat_id": self.telegram_chat, "text": text})

    def _discord(self, text: str) -> None:
        self._post(self.discord_url, {"content": text[:1900]})

    def send(self, text: str) -> None:
        jobs = []
        if self.telegram_token and self.telegram_chat:
            jobs.append(("telegram", self._telegram))
        if self.discord_url:
            jobs.append(("discord", self._discord))
        if not jobs:
            log.warning("chưa cấu hình Telegram/Discord, chỉ ghi log: %s", text)
            return

        def run(name, fn):
            try:
                fn(text)
            except (OSError, ValueError, urllib.error.URLError) as exc:
                log.error("gửi %s thất bại: %s", name, exc)

        threads = [threading.Thread(target=run, args=job, daemon=True) for job in jobs]
        for t in threads:
            t.start()
        for t in threads:
            t.join(self.timeout + 1)


class Sentinel:
    """Ties state, decisions and notifications together."""

    def __init__(self, state: State, notifier: Notifier,
                 status_checks: dict[str, Callable[[], bool]] | None = None,
                 vpn_metrics_checks: dict[str, Callable[[], bool]] | None = None):
        self.state = state
        self.notifier = notifier
        self.status_checks = status_checks or {}
        self.vpn_metrics_checks = vpn_metrics_checks or {}
        self.vpn_metrics_status: dict[str, bool] = {}
        self.current = 1

    def message(self, d: Decision) -> str:
        if d.row in OK_ROWS:
            return f"✅ [RESOLVED] Sentinel: trở lại bình thường (dòng {d.row}, mã {d.code})"
        icon = "🔴" if d.level == "critical" else "🟠"
        return f"{icon} [{d.level.upper()}] Sentinel dòng {d.row}: {d.text} (mã {d.code})"

    def tick(self) -> Decision:
        """Evaluate once; notify only when the effective row changes."""
        d = self.state.decide()
        prev, self.current = self.current, d.row
        if d.row != prev and not (prev in OK_ROWS and d.row in OK_ROWS):
            log.info("đổi dòng %s -> %s (mã %s)", prev, d.row, d.code)
            self.notifier.send(self.message(d))
        return d

    def probe_vpn_metrics(self) -> dict[str, bool]:
        """Optional diagnostic scrape of AM / Engine /metrics over VPN."""
        results = {}
        for name, check in self.vpn_metrics_checks.items():
            try:
                results[name] = bool(check())
            except Exception as exc:
                log.warning("scrape metrics %s lỗi: %s", name, exc)
                results[name] = False
        self.vpn_metrics_status = results
        return results

    def status(self) -> dict[str, str]:
        out = {}
        for node, check in self.status_checks.items():
            try:
                out[node] = "up" if check() else "down"
            except Exception as exc:  # a broken check must not break /status
                log.warning("kiểm tra %s lỗi: %s", node, exc)
                out[node] = "down"
        return out

    def snapshot(self) -> dict:
        d = self.state.decide()
        snap = {"row": d.row, "raw_row": d.raw_row, "pending_row4": d.pending,
                "code": d.code, "bits": dict(zip(BITS, (c == "1" for c in d.code))),
                "level": d.level, "text": d.text}
        if self.vpn_metrics_checks:
            snap["vpn_metrics"] = dict(self.vpn_metrics_status)
        return snap


def make_handler(sentinel: Sentinel, path_name: str, token: str, token_required: bool):
    """Handler bound to one listener. ``path_name`` is the network path of that listener."""

    class Handler(BaseHTTPRequestHandler):
        server_version = "moni-sentinel"

        def log_message(self, fmt, *args):
            log.debug("%s %s", path_name, fmt % args)

        def _reply(self, code: int, payload) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def _authorized(self) -> bool:
            header = self.headers.get("Authorization", "")
            given = header[7:] if header.startswith("Bearer ") else ""
            if not given:
                return not token_required
            return bool(token) and hmac.compare_digest(given.encode(), token.encode())

        def do_GET(self):
            url = urllib.parse.urlsplit(self.path)
            if url.path == "/healthz":
                return self._reply(200, {"ok": True, "listener": path_name})
            if url.path in ("/status", "/state"):
                if not self._authorized():
                    return self._reply(401, {"error": "unauthorized"})
                if url.path == "/status":
                    return self._reply(200, sentinel.status())
                return self._reply(200, sentinel.snapshot())
            return self._reply(404, {"error": "not found"})

        def do_POST(self):
            url = urllib.parse.urlsplit(self.path)
            if url.path != "/heartbeat":
                return self._reply(404, {"error": "not found"})
            if not self._authorized():
                return self._reply(401, {"error": "unauthorized"})
            query = urllib.parse.parse_qs(url.query)
            stage = (query.get("stage") or [""])[0]
            claimed = (query.get("path") or [path_name])[0]
            if stage not in STAGES:
                return self._reply(400, {"error": "stage must be am or engine"})
            if claimed != path_name:
                return self._reply(400, {"error": f"path={claimed} sent to the {path_name} listener"})
            length = int(self.headers.get("Content-Length") or 0)
            if length > MAX_BODY:
                return self._reply(413, {"error": "body too large"})
            if length:
                self.rfile.read(length)   # Alertmanager payload; content is not needed
            sentinel.state.beat(stage, path_name)
            return self._reply(200, {"ok": True, "stage": stage, "path": path_name})

    return Handler


def http_check(url: str, timeout: float = 3.0) -> Callable[[], bool]:
    def check() -> bool:
        try:
            with urllib.request.urlopen(url, timeout=timeout) as resp:
                return 200 <= resp.status < 400
        except (OSError, urllib.error.URLError):
            return False
    return check


def parse_status_checks(spec: str) -> dict[str, Callable[[], bool]]:
    """``node=url,node2=self``; ``self`` reports up while Sentinel itself runs."""
    checks = {}
    for item in filter(None, (part.strip() for part in spec.split(","))):
        node, _, target = item.partition("=")
        if not node or not target:
            raise ValueError(f"bad SENTINEL_STATUS_CHECKS item: {item!r}")
        checks[node] = (lambda: True) if target == "self" else http_check(target)
    return checks


def read_secret(path: str) -> str:
    if not path:
        return ""
    with open(path, encoding="utf-8") as fh:
        return fh.read().strip()


def split_bind(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    return host, int(port)


def loop(interval: float, fn: Callable[[], None], stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            fn()
        except Exception:
            log.exception("vòng lặp nền lỗi")
        stop.wait(interval)


def main() -> None:
    logging.basicConfig(level=os.environ.get("SENTINEL_LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    token = read_secret(os.environ.get("SENTINEL_TOKEN_FILE", ""))
    if not token:
        raise SystemExit("SENTINEL_TOKEN_FILE is required (shared Bearer token)")
    state = State()
    notifier = Notifier(
        telegram_token=read_secret(os.environ.get("TELEGRAM_BOT_TOKEN_FILE", "")),
        telegram_chat=os.environ.get("TELEGRAM_CHAT_ID", ""),
        discord_url=read_secret(os.environ.get("DISCORD_WEBHOOK_URL_FILE", "")),
    )
    vpn_metrics = parse_status_checks(os.environ.get("SENTINEL_VPN_METRICS_CHECKS", ""))
    sentinel = Sentinel(
        state,
        notifier,
        parse_status_checks(os.environ.get("SENTINEL_STATUS_CHECKS", "cloud-workload=self")),
        vpn_metrics_checks=vpn_metrics,
    )
    probe = http_check(os.environ.get("SENTINEL_VM2_PROBE_URL", "http://workload-vm2:9100/metrics"))

    def run_probes() -> None:
        state.probe_result(probe())
        if vpn_metrics:
            sentinel.probe_vpn_metrics()

    servers = []
    for name, env, required in (("tailscale", "SENTINEL_TAILSCALE_BIND", False),
                                ("public", "SENTINEL_PUBLIC_BIND", True)):
        bind = os.environ.get(env, "")
        if not bind:
            log.warning("%s chưa đặt, bỏ qua listener %s", env, name)
            continue
        server = ThreadingHTTPServer(split_bind(bind), make_handler(sentinel, name, token, required))
        servers.append(server)
        threading.Thread(target=server.serve_forever, daemon=True, name=f"http-{name}").start()
        log.info("listener %s trên %s (token %s)", name, bind, "bắt buộc" if required else "tùy chọn")
    if not servers:
        raise SystemExit("set SENTINEL_TAILSCALE_BIND and/or SENTINEL_PUBLIC_BIND")

    stop = threading.Event()
    threading.Thread(target=loop, args=(float(os.environ.get("SENTINEL_PROBE_INTERVAL", "30")),
                                        run_probes, stop), daemon=True).start()
    try:
        loop(float(os.environ.get("SENTINEL_EVAL_INTERVAL", "15")), sentinel.tick, stop)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for server in servers:
            server.shutdown()


if __name__ == "__main__":
    main()
