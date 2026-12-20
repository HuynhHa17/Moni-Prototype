import json
import logging
import os
import signal
import sqlite3
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from core.correlator import DOWN, UNKNOWN, UP
from delivery.metrics import METRICS, Metrics
from delivery.payload import (
    MAX_BODY, VALID_STATUS, ZERO_TIME, PayloadError, normalize_alert, parse_payload,
    parse_payload_with_meta,
)
from engine import (
    ANOMALY, ANOMALY_PREFIX, BYPASS_ALERTS, NODE_LABELS, RECOVERY_GRACE, SEVERITY_ORDER,
    STATE_LABEL, VALID_STATES, WATCHDOG, Engine, IncidentView, _alert_name,
    _empty_dag, _max_severity, episode_key, is_db_error,
)
from storage import store

__all__ = [
    "ANOMALY", "ANOMALY_PREFIX", "BYPASS_ALERTS", "DOWN", "Engine",
    "HEALTH_SCOPE", "Handler", "IncidentView", "MAX_BODY", "METRICS", "Metrics",
    "NODE_LABELS", "PayloadError", "RECOVERY_GRACE", "SEVERITY_ORDER", "STATE_LABEL",
    "UNKNOWN", "UP", "VALID_STATES", "VALID_STATUS", "WATCHDOG", "ZERO_TIME",
    "_alert_name", "_empty_dag", "_max_severity", "_target_label",
    "episode_key", "is_db_error", "main", "normalize_alert", "parse_payload",
    "parse_payload_with_meta",
]

HEALTH_SCOPE = "tiến trình webhook chạy và CSDL mở được, lấy được khóa ghi; không kiểm tra Alertmanager hay Prometheus"

log = logging.getLogger("webhook")


class Handler(BaseHTTPRequestHandler):
    server_version = "moni-webhook"
    _engine_lock = threading.Lock()

    def _metrics(self) -> Metrics:
        return getattr(self.server, "metrics", METRICS)

    def _engine(self) -> Engine:
        engine = getattr(self.server, "engine", None)
        if engine is None:
            with Handler._engine_lock:
                engine = getattr(self.server, "engine", None)
                if engine is None:
                    engine = Engine(self.server.db_path, metrics=self._metrics())
                    self.server.engine = engine
        return engine

    def _reply(self, code, payload, path_label=None):
        self._metrics().inc_request(path_label or self.path, code)
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/metrics":
            body = self._metrics().render().encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return

        if self.path != "/health":
            self._reply(404, {"error": "không có đường dẫn này"})
            return

        try:
            store.check(self.server.db_path)
        except (sqlite3.Error, store.StoreError) as exc:
            self._metrics().inc_db_error()
            log.error("health: CSDL lỗi: %s", exc)
            self._reply(503, {"status": "error", "db": "không mở hoặc không ghi được", "scope": HEALTH_SCOPE})
            return
        self._reply(200, {"status": "ok", "db": "ok", "scope": HEALTH_SCOPE})

    def do_POST(self):
        if self.path not in ("/alerts", "/incidents/action"):
            self._reply(404, {"error": "không có đường dẫn này"})
            return

        raw_length = self.headers.get("Content-Length")
        try:
            length = int(raw_length) if raw_length is not None else 0
        except ValueError:
            self._reply(400, {"error": "Content-Length không hợp lệ"})
            return
        if length <= 0 or length > MAX_BODY:
            self._reply(400, {"error": "Content-Length thiếu hoặc quá lớn"})
            return

        raw_body = self.rfile.read(length)
        if self.path == "/incidents/action":
            try:
                body = json.loads(raw_body.decode("utf-8"))
                if not isinstance(body, dict):
                    raise ValueError("JSON body must be an object")
                inc_id = int(body["incident_id"])
                action = str(body["action"])
                actor = str(body.get("actor") or "cli")
                note = str(body.get("note") or "")
            except (KeyError, TypeError, ValueError) as exc:
                self._reply(400, {"error": f"payload /incidents/action không hợp lệ: {exc}"})
                return
            engine = self._engine()
            try:
                ok, code, msg, updated = engine.apply_operator_action(inc_id, action, actor, note=note)
            except Exception as exc:
                if is_db_error(exc):
                    self._metrics().inc_db_error()
                    self._metrics().set_ready(False)
                log.error("lỗi xử lý /incidents/action: %s", exc)
                self._reply(500, {"error": "CSDL không sẵn sàng khi ghi nhận thao tác NOC"})
                return
            self._reply(code, {"ok": ok, "message": msg, "incident": updated})
            return

        try:
            group_key, alerts, truncated = parse_payload_with_meta(raw_body)
        except PayloadError as exc:
            log.warning("từ chối payload: %s", exc)
            self._reply(400, {"error": str(exc)})
            return

        if truncated > 0:
            self._metrics().inc_truncated(truncated)
            log.warning("Alertmanager cắt bớt %d alert trong notification groupKey=%s", truncated, group_key)

        engine = self._engine()
        outcomes, code = engine.process(group_key, alerts)
        self._metrics().inc_outcomes(outcomes)
        for a, outcome in zip(alerts, outcomes):
            log.info(
                "lưu alert outcome=%s status=%s alertname=%s host=%s fingerprint=%s startsAt=%s endsAt=%s",
                outcome, a["status"], a["alertname"], a["host"], a["fingerprint"],
                a["starts_at"], a["ends_at"],
            )
        if code != 200:
            # 5xx makes Alertmanager resend (CLN-02); nothing went to Telegram.
            self._reply(code, {"error": "Engine chưa ghi được CSDL hoặc lỗi xử lý, Alertmanager sẽ gửi lại",
                               "outcomes": outcomes})
            return
        self._reply(200, {"accepted": len(alerts), "outcomes": outcomes})

    def log_message(self, fmt, *args):
        log.debug("%s - %s", self.address_string(), fmt % args)


def _target_label(db_target: str) -> str:
    if store.is_postgres(db_target):
        return "postgresql://<configured>"
    return db_target


def main():
    logging.basicConfig(
        level=os.environ.get("WEBHOOK_LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(message)s",
    )
    port = int(os.environ.get("WEBHOOK_PORT", "8080"))
    db_target = os.environ.get("WEBHOOK_DSN") or os.environ.get("WEBHOOK_DB", "history.db")
    try:
        store.init_db(db_target)
    except Exception as exc:
        # Start anyway: /alerts answers 500 (Alertmanager resends) until the database answers.
        METRICS.inc_db_error()
        log.error("chưa khởi tạo được CSDL, /alerts trả 500 tới khi CSDL sống lại: %s", exc)

    engine = Engine.from_env(db_target, metrics=METRICS)
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.db_path = db_target
    server.metrics = METRICS
    server.engine = engine

    threading.Thread(target=engine.reconciler.startup, name="reconciler", daemon=True).start()
    ticker = engine.start_ticker()
    tg_poller = engine.start_telegram_poller()

    def _handle_signal(signum, _frame):
        log.info("nhận tín hiệu %s, đang dừng webhook an toàn...", signum)
        ticker.set()
        tg_poller.set()
        threading.Thread(target=server.shutdown, daemon=True).start()

    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, _handle_signal)

    log.info("webhook lắng nghe cổng %s, đường dẫn POST /alerts, GET /health, GET /metrics, CSDL %s",
             port, _target_label(db_target))
    try:
        server.serve_forever()
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
