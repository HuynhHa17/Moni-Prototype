import threading
from collections import Counter

_FAILOPEN_STAGES = ("ingest", "correlator", "flap", "notifier")


class Metrics:
    """Bộ đếm Prometheus nội bộ cho tiến trình webhook."""

    def __init__(self):
        self._lock = threading.Lock()
        self.requests = Counter()
        self.alerts = Counter()
        self.db_errors = 0
        self.truncated_alerts = 0
        self.failopen = Counter()
        self.telegram_errors = 0
        self.last_processed = 0.0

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

    def inc_failopen(self, stage: str) -> None:
        with self._lock:
            self.failopen[stage] += 1

    def inc_telegram_error(self) -> None:
        with self._lock:
            self.telegram_errors += 1

    def set_last_processed(self, epoch: float) -> None:
        with self._lock:
            self.last_processed = max(self.last_processed, float(epoch))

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
                "# HELP moni_engine_failopen_total Notification batches sent through Fail-Open, by failing stage.",
                "# TYPE moni_engine_failopen_total counter",
            ])
            for stage in sorted(set(_FAILOPEN_STAGES) | set(self.failopen)):
                lines.append(f'moni_engine_failopen_total{{stage="{stage}"}} {self.failopen[stage]}')
            lines.extend([
                "# HELP moni_engine_telegram_errors_total Telegram calls of the Notifier that failed and are retried later.",
                "# TYPE moni_engine_telegram_errors_total counter",
                f"moni_engine_telegram_errors_total {self.telegram_errors}",
            ])
        return "\n".join(lines) + "\n"


METRICS = Metrics()
