import threading
from collections import Counter


class Metrics:
    """Bộ đếm Prometheus nội bộ cho tiến trình webhook."""

    def __init__(self):
        self._lock = threading.Lock()
        self.requests = Counter()
        self.alerts = Counter()
        self.db_errors = 0
        self.truncated_alerts = 0
        self.telegram_errors = 0
        # L1/L15: every reason from 0, or increase() misses the first error of a series
        self.telegram_errors_by_reason = Counter(
            {"chat_migrated": 0, "network": 0, "other": 0, "rate_limited": 0})
        self.last_processed = 0.0
        self.ready = 1
        self.incidents_recovering = 0
        self.incidents_unacked = 0
        self.incidents_awaiting_close = 0
        self.residual_suppressed = 0

    def inc_request(self, path: str, code: int) -> None:
        with self._lock:
            self.requests[(path, str(code))] += 1

    def inc_outcomes(self, outcomes) -> None:
        with self._lock:
            for outcome in outcomes:
                self.alerts[outcome] += 1

    def inc_db_error(self) -> None:
        with self._lock:
            self.db_errors += 1

    def inc_truncated(self, count: int) -> None:
        if count > 0:
            with self._lock:
                self.truncated_alerts += count

    def inc_telegram_error(self, reason: str | None = "other") -> None:
        if reason is None:  # L2: a call skipped while backing off is not an error
            return
        with self._lock:
            self.telegram_errors += 1
            self.telegram_errors_by_reason[reason] += 1

    def set_last_processed(self, epoch: float) -> None:
        with self._lock:
            self.last_processed = max(self.last_processed, float(epoch))

    def set_recovering(self, count: int) -> None:
        with self._lock:
            self.incidents_recovering = int(count)

    def set_noc_backlog(self, unacked: int, awaiting_close: int) -> None:
        with self._lock:
            self.incidents_unacked = int(unacked)
            self.incidents_awaiting_close = int(awaiting_close)

    def inc_residual_suppressed(self, count: int = 1) -> None:
        if count > 0:
            with self._lock:
                self.residual_suppressed += count

    def set_ready(self, ready: bool) -> None:
        with self._lock:
            self.ready = 1 if ready else 0

    def render(self) -> str:
        lines = [
            "# HELP moni_webhook_requests_total Total HTTP requests handled by moni-webhook.",
            "# TYPE moni_webhook_requests_total counter",
        ]
        with self._lock:
            for (path, code), value in sorted(self.requests.items()):
                lines.append(f'moni_webhook_requests_total{{path="{path}",code="{code}"}} {value}')
            lines.extend([
                "# HELP moni_webhook_alerts_total Total alerts recorded by outcome.",
                "# TYPE moni_webhook_alerts_total counter",
            ])
            for outcome, value in sorted(self.alerts.items()):
                lines.append(f'moni_webhook_alerts_total{{outcome="{outcome}"}} {value}')
            lines.extend([
                "# HELP moni_webhook_db_errors_total Total database errors encountered by moni-webhook.",
                "# TYPE moni_webhook_db_errors_total counter",
                f"moni_webhook_db_errors_total {self.db_errors}",
                "# HELP moni_webhook_truncated_alerts_total Total alerts truncated by Alertmanager payloads.",
                "# TYPE moni_webhook_truncated_alerts_total counter",
                f"moni_webhook_truncated_alerts_total {self.truncated_alerts}",
                "# HELP engine_last_processed_timestamp_seconds Unix time of the last Watchdog that went through the Engine.",
                "# TYPE engine_last_processed_timestamp_seconds gauge",
                f"engine_last_processed_timestamp_seconds {self.last_processed:.3f}",
                "# HELP moni_engine_telegram_errors_total Telegram calls of the Notifier that failed and are retried later.",
                "# TYPE moni_engine_telegram_errors_total counter",
            ])
            for reason, value in sorted(self.telegram_errors_by_reason.items()):
                lines.append(f'moni_engine_telegram_errors_total{{reason="{reason}"}} {value}')
            lines.extend([
                "# HELP moni_engine_ready 1 when Engine can read/write PostgreSQL, 0 when DB is unreachable (triggers Fail-Open).",
                "# TYPE moni_engine_ready gauge",
                f"moni_engine_ready {self.ready}",
                "# HELP moni_engine_incidents_recovering Open incidents whose root is healthy again (ENG-07).",
                "# TYPE moni_engine_incidents_recovering gauge",
                f"moni_engine_incidents_recovering {self.incidents_recovering}",
                "# HELP moni_engine_incidents_unacked Incidents not yet acknowledged by any NOC operator (NOC-01).",
                "# TYPE moni_engine_incidents_unacked gauge",
                f"moni_engine_incidents_unacked {self.incidents_unacked}",
                "# HELP moni_engine_incidents_awaiting_close Incidents not yet operationally closed by NOC (NOC-01).",
                "# TYPE moni_engine_incidents_awaiting_close gauge",
                f"moni_engine_incidents_awaiting_close {self.incidents_awaiting_close}",
                "# HELP moni_engine_residual_suppressed_total Residual episodes kept off new cards after a recovery hold (ENG-07).",
                "# TYPE moni_engine_residual_suppressed_total counter",
                f"moni_engine_residual_suppressed_total {self.residual_suppressed}",
            ])
        return "\n".join(lines) + "\n"


METRICS = Metrics()
