import json
import logging
import os
import signal
import sqlite3
import threading
import time
from collections import Counter
from dataclasses import dataclass, field
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import pathlib

import store
from clock import RealClock, format_time, parse_time
from correlator import DOWN, UNKNOWN, UP, Buffering, attribute, evaluate
from dag import Dag, load_json as load_dag_json
from failopen import FailOpen, read_wal
from flap import FlapDampener
from notifier import (
    LogOnlyTelegram, Notifier, NotifierStoreError, RateLimitedTelegram, TelegramClient, TelegramError,
    is_telegram_id, render_card,
)
from reconciler import Reconciler
from sentinel_client import SentinelClient, SentinelStatus, vpn_tunnel_obs
from ttl_forecaster import TtlForecaster, format_ttl
from watermark import (
    AZURE, DEFAULT_LAGS, MAX_TIMEOUT, PROMETHEUS, IncidentClock, Watermarks, descendants, source_of,
)

ZERO_TIME = "0001-01-01T00:00:00Z"
VALID_STATUS = ("firing", "resolved")
MAX_BODY = 1024 * 1024  # 1 MiB, đủ cho một notification

HEALTH_SCOPE = "tiến trình webhook chạy và CSDL mở được, lấy được khóa ghi; không kiểm tra Alertmanager hay Prometheus"

log = logging.getLogger("webhook")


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


class PayloadError(ValueError):
    """Payload không đúng định dạng webhook v4 của Alertmanager."""


def normalize_alert(alert, index):
    """Kiểm tra một phần tử của alerts[] và trả về bản đã chuẩn hóa."""
    where = f"alerts[{index}]"
    if not isinstance(alert, dict):
        raise PayloadError(f"{where} phải là object")

    status = alert.get("status")
    if status not in VALID_STATUS:
        raise PayloadError(f"{where}.status phải là firing hoặc resolved")

    fingerprint = alert.get("fingerprint")
    if not isinstance(fingerprint, str) or not fingerprint:
        raise PayloadError(f"{where}.fingerprint thiếu hoặc rỗng")

    starts_at = alert.get("startsAt")
    if not isinstance(starts_at, str) or not starts_at or starts_at == ZERO_TIME:
        raise PayloadError(f"{where}.startsAt thiếu hoặc không hợp lệ")

    labels = alert.get("labels")
    if not isinstance(labels, dict) or not labels.get("alertname"):
        raise PayloadError(f"{where}.labels phải có alertname")

    annotations = alert.get("annotations") or {}
    if not isinstance(annotations, dict):
        raise PayloadError(f"{where}.annotations phải là object")

    ends_at = alert.get("endsAt")
    if ends_at in (None, "", ZERO_TIME):
        ends_at = None  # chưa có giờ kết thúc, không tự tạo

    return {
        "status": status,
        "fingerprint": fingerprint,
        "starts_at": starts_at,
        "ends_at": ends_at,
        "alertname": labels["alertname"],
        "host": labels.get("host"),
        "service": labels.get("service"),
        "severity": labels.get("severity"),
        "labels": labels,
        "annotations": annotations,
    }


def parse_payload_with_meta(body):
    """Đọc body JSON, trả về (group_key, danh sách alert đã chuẩn hóa, truncated_alerts)."""
    try:
        data = json.loads(body)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PayloadError(f"body không phải JSON: {exc}") from None

    if not isinstance(data, dict):
        raise PayloadError("body phải là object JSON")
    if data.get("version") != "4":
        raise PayloadError("chỉ hỗ trợ webhook version 4")

    alerts = data.get("alerts")
    if not isinstance(alerts, list) or not alerts:
        raise PayloadError("alerts phải là danh sách không rỗng")

    truncated = data.get("truncatedAlerts") or 0
    if not isinstance(truncated, int) or truncated < 0:
        truncated = 0

    # Trạng thái lấy từ TỪNG alert, không lấy data["status"] của cả nhóm.
    normalized = [normalize_alert(a, i) for i, a in enumerate(alerts)]
    return data.get("groupKey"), normalized, truncated


def parse_payload(body):
    """Đọc body JSON, trả về (group_key, danh sách alert đã chuẩn hóa)."""
    group_key, normalized, _ = parse_payload_with_meta(body)
    return group_key, normalized



# ---------------------------------------------------------------------------
# Correlation & Blast Radius Engine (spec v12, section 3).
#
#   1. Ingest       -> episodes / events
#   2. Correlator   -> evaluate / attribute (+ Sentinel /status), incidents,
#                      incident_episodes
#   3. TTL          -> Prometheus; a failure only gives "TTL = ?"
#   4. Flap         -> incidents.flapping
#   5. Notifier     -> Telegram, sent at once, then edited in place
#
# The watermark is not a stage: it runs after the Notifier and only moves the
# lock fields of incidents (root_locked_at, impact_locked_at,
# stabilized_by_timeout). Until root_locked_at is set, the Correlator may move
# an incident to an earlier root cause while keeping its id and its card.
#
# Ingest, Correlator, Flap and Notifier failures switch the batch to the
# Fail-Open path, which never touches the database. Watchdog forwarding and
# engine_last_processed_timestamp_seconds run before any of them and do not
# use the database either.

WATCHDOG = "Watchdog"
STATE_LABEL = "moni_state"   # down (default) | buffering | unknown | anomaly
# moni_state: anomaly marks a symptom that is not an outage (high CPU, memory,
# disk, SLO burn, z-score anomalies). It never becomes obs(v): it does not
# propagate through the DAG and has no blast radius. It joins an open incident
# whose branch covers its node, or else gets an anomaly card of its own.
ANOMALY = "anomaly"
ANOMALY_PREFIX = "anomaly:"
# Alert label -> DAG node, most specific first: a service alert lands on the
# service node, not on its machine. A value only matches a node id or alias.
NODE_LABELS = ("node", "service", "container_label_com_docker_compose_service", "host")
SEVERITY_ORDER = ("info", "warning", "critical")
_FAILOPEN_STAGES = ("ingest", "correlator", "flap", "notifier")
# Alerts about the Engine itself: Alertmanager sends them straight to Telegram
# (telegram-direct). They never become incident cards.
BYPASS_ALERTS = frozenset({"EngineDown", "EngineLagging", "EngineFailOpen"})
# Recovery stagger: when a root recovers, its former symptoms may still fire
# until Prometheus' next scrape/evaluation. They get this long before they may
# open an incident of their own (no 4-second ghost cards).
RECOVERY_GRACE = 30.0


@dataclass
class IncidentView:
    """What the Notifier needs to draw one incident card."""

    incident_id: int
    root_cause: str
    root_node: str | None
    t0: str
    status: str = "open"
    severity: str = "warning"
    blast_radius: dict = field(default_factory=dict)
    alerts: list = field(default_factory=list)
    keys: list = field(default_factory=list)
    created: bool = False
    relocated_from: str | None = None
    merged_into: int | None = None
    superseded_by: int | None = None     # ENG-04: its alerts still fire under another incident
    superseded_root: str = ""
    episode_ids: list = field(default_factory=list)
    flapping: bool = False
    ttl: dict = field(default_factory=dict)
    root_ttl: str | None = None
    root_locked: bool = False
    impact_locked: bool = False
    stabilized_by_timeout: bool = False
    dag_version: str = ""
    stored_flapping: bool = False

    @property
    def kind(self) -> str:
        return ANOMALY if self.root_cause.startswith(ANOMALY_PREFIX) else "incident"

    def card(self) -> dict:
        return {
            "kind": self.kind,
            "incident_id": self.incident_id, "root_cause": self.root_cause,
            "status": self.status, "severity": self.severity,
            "blast_radius": self.blast_radius, "alerts": self.alerts,
            "flapping": self.flapping, "ttl": self.ttl, "root_ttl": self.root_ttl,
            "root_locked": self.root_locked, "impact_locked": self.impact_locked,
            "stabilized_by_timeout": self.stabilized_by_timeout,
            "t0": self.t0, "dag_version": self.dag_version,
        }

    def text(self) -> str:
        if self.superseded_by is not None:
            return (f"↪ Sự cố #{self.incident_id} ({self.root_cause}) được thay thế bởi sự cố "
                    f"#{self.superseded_by} (gốc mới: {self.superseded_root}); các cảnh báo vẫn đang firing.")
        if self.merged_into is not None:
            return (f"↪ Sự cố #{self.incident_id} ({self.root_cause}) đã gộp vào sự cố "
                    f"#{self.merged_into}: gốc thật nằm ở tầng dưới.")
        return render_card(self.card())


def _empty_dag() -> Dag:
    return Dag(nodes={}, edges=[])


def _max_severity(values) -> str:
    best = "warning" if not values else "info"
    for value in values:
        value = (value or "warning").lower()
        if value in SEVERITY_ORDER and SEVERITY_ORDER.index(value) > SEVERITY_ORDER.index(best):
            best = value
    return best


def episode_key(fingerprint: str, starts_at: str) -> tuple:
    """(fingerprint, startsAt) compared by instant, not by text.

    PostgreSQL returns TIMESTAMPTZ rounded to milliseconds while Alertmanager
    may send nanoseconds, so the raw strings of one episode can differ.
    """
    try:
        return fingerprint, round(parse_time(starts_at), 3)
    except (TypeError, ValueError):
        return fingerprint, starts_at


def is_db_error(exc: BaseException) -> bool:
    """Errors of the database itself: the only ones that justify Fail-Open."""
    if isinstance(exc, (NotifierStoreError, store.StoreError, sqlite3.Error)):
        return True
    psycopg = getattr(store, "psycopg", None)
    return psycopg is not None and isinstance(exc, psycopg.Error)


def _alert_name(ep: dict) -> str:
    """``Alert@service``, else ``Alert@host``: two services on one host stay apart."""
    where = ep.get("service") or ep.get("host")
    return f"{ep['alertname']}@{where}" if where else ep["alertname"]


class Engine:
    def __init__(self, db_target, clock=None, dag=None, notifier=None, failopen=None,
                 sentinel=None, forecaster=None, flap=None, watermarks=None,
                 metrics=None, async_heartbeat=True, recovery_grace=RECOVERY_GRACE,
                 active_sources=None):
        self.db_target = db_target
        self.clock = clock or RealClock()
        self.dag = dag or _empty_dag()
        telegram = RateLimitedTelegram(LogOnlyTelegram(), self.clock)
        self.notifier = notifier or Notifier(telegram, "local", self.clock)
        self.failopen = failopen or FailOpen(self.notifier.telegram, self.notifier.chat_id,
                                             _default_wal(db_target), self.clock)
        self.sentinel = sentinel or SentinelClient()
        self.forecaster = forecaster or TtlForecaster()
        self.flap = flap or FlapDampener()
        lags = dict(DEFAULT_LAGS)
        for node in self.dag.nodes.values():
            lags.setdefault(source_of(node), DEFAULT_LAGS[PROMETHEUS])
        self.watermarks = watermarks or Watermarks(lags)
        self.metrics = metrics or METRICS
        self.async_heartbeat = async_heartbeat
        self.recovery_grace = float(recovery_grace)
        # Telemetry sources actually deployed (ENGINE_SOURCES). A source of the
        # topology that nothing scrapes yet (oob before DC-01, azure before
        # CLD-03) never reports, so a watermark waiting for it could only end
        # by timeout. It is left out of S(I) until it is deployed.
        # None (tests, library use) keeps every source of the spec.
        self.active_sources = (set(DEFAULT_LAGS) if active_sources is None
                               else set(active_sources) | {PROMETHEUS})
        self.reconciler = None

        self._lock = threading.RLock()
        self._recover_lock = threading.Lock()
        self._unknown: set[str] = set()              # fingerprints forced to UNKNOWN
        self._clocks: dict[int, IncidentClock] = {}  # incident_id -> watermark clock
        self._card_of_key: dict[tuple, str] = {}     # (fingerprint, starts_at) -> message_id
        self._last_incident_of_root: dict[str, int] = {}
        self._merged_messages: set[str] = set()      # Fail-Open messages already turned into "↪"
        self._grace: dict[int, float] = {}           # episode id -> no own incident before this time
        self._dag_saved = False
        self._obs: dict = {}
        self.failopen_active = False

    # -- configuration -----------------------------------------------------------

    @classmethod
    def from_env(cls, db_target, metrics=None):
        clock = RealClock()
        dag = None
        dag_path = os.environ.get("WEBHOOK_DAG", "")
        if dag_path and pathlib.Path(dag_path).exists():
            dag = load_dag_json(json.loads(pathlib.Path(dag_path).read_text(encoding="utf-8")))
            log.info("DAG dag_version=%s (%d node) từ %s", dag.version, len(dag.nodes), dag_path)
        elif dag_path:
            log.warning("không thấy WEBHOOK_DAG=%s: mỗi cảnh báo thành một sự cố riêng", dag_path)

        token = os.environ.get("TELEGRAM_BOT_TOKEN", "")
        token_file = os.environ.get("TELEGRAM_BOT_TOKEN_FILE", "")
        if token_file and pathlib.Path(token_file).exists():
            token = pathlib.Path(token_file).read_text(encoding="utf-8").strip()
        chat_id = os.environ.get("TELEGRAM_CHAT_ID", "")
        if token and chat_id:
            client = TelegramClient(token, os.environ.get("TELEGRAM_API_URL", "https://api.telegram.org"))
        else:
            log.warning("chưa cấu hình TELEGRAM_BOT_TOKEN(_FILE) và TELEGRAM_CHAT_ID: chỉ ghi log thay vì gửi")
            client, chat_id = LogOnlyTelegram(), chat_id or "local"
        telegram = RateLimitedTelegram(client, clock)
        notifier = Notifier(telegram, chat_id, clock)
        wal = os.environ.get("WEBHOOK_FAILOPEN_WAL") or _default_wal(
            os.environ.get("WEBHOOK_DB", "history.db"))
        failopen = FailOpen(telegram, chat_id, wal, clock)
        sentinel = SentinelClient(
            url=os.environ.get("SENTINEL_URL", ""),
            tailscale_url=os.environ.get("SENTINEL_TAILSCALE_URL", ""),
            token_file=os.environ.get("SENTINEL_TOKEN_FILE") or None,
        )
        prometheus = os.environ.get("PROMETHEUS_URL", "")
        active = {s.strip() for s in os.environ.get("ENGINE_SOURCES", PROMETHEUS).split(",") if s.strip()}
        unknown = active - set(DEFAULT_LAGS)
        if unknown:
            log.warning("ENGINE_SOURCES có nguồn không biết, bỏ qua: %s", ", ".join(sorted(unknown)))
        log.info("watermark chờ các nguồn: %s", ", ".join(sorted(active & set(DEFAULT_LAGS) | {PROMETHEUS})))
        engine = cls(db_target, clock=clock, dag=dag, notifier=notifier, failopen=failopen,
                     sentinel=sentinel, forecaster=TtlForecaster(prometheus), metrics=metrics,
                     active_sources=active & set(DEFAULT_LAGS))
        engine.reconciler = Reconciler(engine, normalize_alert,
                                       alertmanager_url=os.environ.get("ALERTMANAGER_URL", ""),
                                       prometheus_url=prometheus)
        return engine

    def connect(self):
        return store.connect(self.db_target)

    def _now_text(self) -> str:
        return format_time(self.clock.now())

    # -- alert -> DAG node -----------------------------------------------------------

    def node_of(self, labels: dict) -> str | None:
        for name in NODE_LABELS:
            node = self.dag.resolve(labels.get(name))
            if node is not None:
                return node
        return None

    def _source(self, node: str | None) -> str:
        return source_of(self.dag.nodes[node]) if node else PROMETHEUS

    # -- entry points ----------------------------------------------------------------

    def process(self, group_key, alerts, adopt=None, replay=False):
        """Run one Alertmanager notification through the pipeline.

        Returns (outcomes, http_code). ``adopt`` maps (fingerprint, starts_at)
        to a Fail-Open message the cards should take over. With ``replay`` a
        failure raises instead of going Fail-Open again (the WAL is kept).
        """
        now = self.clock.now()
        outcomes = [None] * len(alerts)
        work = []
        watchdogs = []
        for index, alert in enumerate(alerts):
            if alert["alertname"] == WATCHDOG:
                outcomes[index] = "watchdog"
                watchdogs.append(alert)
            elif alert["alertname"] in BYPASS_ALERTS:
                outcomes[index] = "bypass"  # telegram-direct's job, not an incident
            else:
                work.append((index, alert))
        if watchdogs:
            self._watchdog(watchdogs, now)          # no database, even in Fail-Open
        if not work:
            return outcomes, 200
        batch = [alert for _, alert in work]
        adopt = {**self._pending_adopt(), **{episode_key(*key): mid for key, mid in (adopt or {}).items()}}

        with self._lock:
            stage = "ingest"
            sent_message = None
            try:
                conn = self.connect()
                try:
                    recorded = self._ingest(conn, group_key, batch, now)            # 1
                    for (index, _), outcome in zip(work, recorded):
                        outcomes[index] = outcome
                    stage = "correlator"
                    views, created = self._correlate(conn, now)                       # 2
                    self._forecast(views)                                              # 3
                    stage = "flap"
                    self._dampen(conn, views, batch, created, now)                     # 4
                    stage = "notifier"
                    self._notify(conn, views, adopt, strict=replay)                    # 5
                    self.failopen_active = False
                    self._watermark(conn, views, now)   # side channel, after the Notifier
                finally:
                    conn.close()
            except Exception as exc:
                if replay:
                    raise
                if isinstance(exc, TelegramError):
                    # Telegram, not the database: the episode is stored, the card is retried by tick().
                    self.metrics.inc_telegram_error()
                    log.warning("Telegram lỗi ở bước %s (%s), thử lại ở vòng sau, không Fail-Open", stage, exc)
                    return outcomes, 200
                if isinstance(exc, NotifierStoreError):
                    sent_message = exc.message_id
                if is_db_error(exc):
                    reason = "Engine chưa ghi được CSDL"
                    self.metrics.inc_db_error()
                else:
                    reason = f"Engine lỗi xử lý ở bước {stage} ({type(exc).__name__}), CSDL không liên quan"
                log.error("Engine lỗi ở bước %s (%s: %s), chuyển sang Fail-Open: %s",
                          stage, type(exc).__name__, exc, reason)
                self.metrics.inc_failopen(stage)
                self.failopen_active = True
                known = {}
                for alert in batch:
                    card = self._card_of_key.get(episode_key(alert["fingerprint"], alert["starts_at"]))
                    if card:
                        known[(alert["fingerprint"], alert["starts_at"])] = card
                fallback = self.failopen.handle(batch, stage, known=known, message_id=sent_message,
                                                reason=reason)
                if stage == "ingest":
                    for (index, _), outcome in zip(work, fallback):
                        outcomes[index] = outcome
                    return outcomes, 500
            return outcomes, 200

    def refresh(self) -> bool:
        """Steps 2-5 and the watermark without new alerts (timer, reconciler).

        A failure here is only logged: there is no alert to deliver, so it
        does not count as Fail-Open.
        """
        with self._lock:
            now = self.clock.now()
            try:
                conn = self.connect()
                try:
                    views, created = self._correlate(conn, now)
                    self._forecast(views)
                    self._dampen(conn, views, [], created, now)
                    self._notify(conn, views, self._pending_adopt())
                    self.failopen_active = False
                    self._watermark(conn, views, now)
                finally:
                    conn.close()
                return True
            except Exception as exc:
                log.warning("refresh không chạy được: %s: %s", type(exc).__name__, exc)
                return False

    def tick(self) -> None:
        """One timer round: due edits, then WAL recovery, then refresh."""
        self.notifier.flush(self.connect)
        self._round()
        self.notifier.flush(self.connect)

    def _round(self) -> None:
        """Replay a pending failopen.wal *before* refreshing.

        A refresh first would send new cards for incidents whose
        [FAIL-OPEN] messages are still in the WAL, and the replay could then
        only mark those messages as merged. While the replay fails the WAL is
        kept and nothing else is sent.
        """
        if self.failopen.has_backlog():
            if not self.maybe_recover():
                return
        self.refresh()

    def maybe_recover(self) -> bool:
        """Replay failopen.wal if there is one. False while it cannot be replayed yet."""
        if not self.failopen.has_backlog():
            return True
        if self.reconciler is None:
            return False
        if not self._recover_lock.acquire(blocking=False):
            return False
        try:
            self.reconciler.replay_wal()
            return True
        except Exception as exc:
            log.warning("chưa phát lại được failopen.wal, giữ nguyên WAL: %s: %s", type(exc).__name__, exc)
            return False
        finally:
            self._recover_lock.release()

    def _pending_adopt(self) -> dict:
        """[FAIL-OPEN] messages still waiting in the WAL, by episode.

        Every path that may send a card offers them, so whichever runs first
        (new alert, refresh or replay) turns the raw message into the card.
        """
        if not self.failopen.has_backlog():
            return {}
        pending = {}
        for record in read_wal(self.failopen.wal_path):
            message_id = record.get("message_id")
            if message_id:
                pending.setdefault(episode_key(record["fingerprint"], record["starts_at"]), str(message_id))
        return pending

    def mark_unknown(self, fingerprints) -> None:
        with self._lock:
            self._unknown.update(fingerprints)

    def start_ticker(self, interval: float = 1.0, refresh_every: float = 5.0):
        stop = threading.Event()

        def loop():
            last_refresh = 0.0
            while not stop.wait(interval):
                try:
                    self.notifier.flush(self.connect)
                    if time.monotonic() - last_refresh >= refresh_every:
                        last_refresh = time.monotonic()
                        self._round()
                except Exception:  # the timer must never die
                    log.exception("lỗi vòng hẹn giờ của Engine")

        threading.Thread(target=loop, name="engine-ticker", daemon=True).start()
        return stop

    # -- Watchdog (no database) ---------------------------------------------------

    def _watchdog(self, alerts, now) -> None:
        self.metrics.set_last_processed(now)
        self.watermarks.set_alive(PROMETHEUS, True)
        body = json.dumps({
            "version": "4", "status": "firing", "receiver": "engine",
            "alerts": [{
                "status": a["status"], "labels": a["labels"], "annotations": a["annotations"],
                "startsAt": a["starts_at"], "fingerprint": a["fingerprint"],
            } for a in alerts],
        }, ensure_ascii=False).encode("utf-8")
        if not self.sentinel.heartbeat_targets():
            return
        if self.async_heartbeat:
            threading.Thread(target=self.sentinel.send_heartbeat, args=(body,), daemon=True).start()
        else:
            self.sentinel.send_heartbeat(body)

    # -- 1. Ingest ---------------------------------------------------------------------

    def _ingest(self, conn, group_key, alerts, now):
        outcomes = store.record_alerts(conn, group_key, alerts, received_at=format_time(now))
        for alert in alerts:
            self._unknown.discard(alert["fingerprint"])
            stamp = alert["ends_at"] if alert["status"] == "resolved" and alert["ends_at"] else alert["starts_at"]
            try:
                self.watermarks.observe(self._source(self.node_of(alert["labels"])), parse_time(stamp))
            except ValueError:
                pass
        return outcomes

    # -- 2. Correlator & Blast Radius --------------------------------------------------

    def _ensure_dag(self, conn) -> None:
        if not self._dag_saved:
            store.save_dag_snapshot(conn, self.dag.to_json(), self._now_text())
            self._dag_saved = True

    @staticmethod
    def _is_anomaly(ep: dict) -> bool:
        return str(ep["labels"].get(STATE_LABEL, "")).lower() == ANOMALY

    @staticmethod
    def _anomaly_place(ep: dict) -> str:
        """Where an anomaly that maps to no DAG node happened, for its card."""
        labels = ep["labels"]
        return labels.get("host") or labels.get("instance") or labels.get("alertname") or "unknown"

    def _anomaly_scope(self, root: str, affected: set) -> set:
        """Nodes whose anomalies belong with the incident of ``root``."""
        return {root} | affected | descendants(self.dag, root)

    def _observe(self, node: str, episodes: list, sentinel: SentinelStatus | None):
        states = []
        for ep in episodes:
            if ep["fingerprint"] in self._unknown:
                states.append(UNKNOWN)
                continue
            raw = str(ep["labels"].get(STATE_LABEL, "down")).lower()
            states.append(Buffering(None) if raw == "buffering" else UNKNOWN if raw == "unknown" else DOWN)
        if DOWN in states:
            state = DOWN
        elif any(isinstance(s, Buffering) for s in states):
            state = Buffering(None)
        else:
            state = UNKNOWN
        if node in self._observers and state == DOWN:
            # The tunnel itself (spec 5.1): DOWN only while Sentinel still answers on the public path.
            return vpn_tunnel_obs(0, 1, bool(sentinel and sentinel.reachable))
        if self._source(node) == AZURE and state == DOWN and not any(
                ep["labels"].get("path") == "public_api" for ep in episodes):
            # Seen through the tunnel only: ask Sentinel from inside Azure.
            return sentinel.state(node) if sentinel and sentinel.reachable else UNKNOWN
        return state

    @property
    def _observers(self) -> set:
        return {source for source, _ in self.dag.observations}

    def _correlate(self, conn, now):
        self._ensure_dag(conn)
        stamp = format_time(now)
        # Engine* episodes stored before the bypass filter existed are not incidents:
        # leaving them out lets their stale cards resolve.
        episodes = [ep for ep in store.firing_episodes(conn) if ep["alertname"] not in BYPASS_ALERTS]
        firing_ids = {ep["id"] for ep in episodes}
        by_node: dict[str, list] = {}
        standalone = []
        anomalies: dict[str, list] = {}  # place -> anomaly episodes (never obs)
        for ep in episodes:
            node = self.node_of(ep["labels"])
            if self._is_anomaly(ep):
                # Outside the DAG (monitoring-vm1, Prometheus/Alertmanager self
                # checks) an anomaly is still an anomaly card, keyed by where it is.
                anomalies.setdefault(node or self._anomaly_place(ep), []).append(ep)
            else:
                (by_node.setdefault(node, []) if node else standalone).append(ep)

        sentinel = None
        if any(n in self._observers or self._source(n) == AZURE for n in by_node):
            sentinel = self.sentinel.status()
        obs = {node: self._observe(node, eps, sentinel) for node, eps in by_node.items()}
        self._obs = obs
        attribution = attribute(self.dag, obs)
        roots = list(attribution.roots)
        root_set = set(roots)

        open_incs = {inc["id"]: inc for inc in store.open_incidents(conn)}
        by_root = {inc["root_cause"]: inc for inc in open_incs.values()}
        views: dict[int, IncidentView] = {}
        created: set[int] = set()
        claimed: set[int] = set()

        # Recovery stagger. Done before the roots are opened: in this very round
        # a recovered root's symptoms already look like roots of their own.
        self._grace = {ep_id: until for ep_id, until in self._grace.items() if until > now}
        for inc in open_incs.values():
            if inc["root_cause"] in obs and obs[inc["root_cause"]] != UP:
                continue  # root still abnormal
            for ep_id, role in store.episodes_of_incident(conn, inc["id"]):
                if role == "symptom":
                    self._grace.setdefault(ep_id, now + self.recovery_grace)

        def waiting_out_grace(key, eps) -> bool:
            """No incident yet and every episode still in its recovery grace."""
            return key not in by_root and bool(eps) and all(
                self._grace.get(ep["id"], 0.0) > now for ep in eps)

        waiting = {root for root in roots if waiting_out_grace(root, by_node.get(root, []))}

        # An anomaly keeps its own open card if it has one; otherwise it joins the
        # first root (by id order of the DAG walk) whose branch covers its node.
        anomaly_home: dict[str, str] = {}
        for node in sorted(anomalies):
            if ANOMALY_PREFIX + node in by_root:
                continue
            for root in roots:
                if root in waiting:
                    continue  # skipped this round: the anomaly must not vanish with it
                affected = {n for n, _ in attribution.impact[root]}
                if node in self._anomaly_scope(root, affected):
                    anomaly_home[node] = root
                    break

        def build(inc_id, root, node, eps_root, symptoms, radius, t0):
            inc = store.get_incident(conn, inc_id)
            linked = list(eps_root) + list(symptoms)
            severity = _max_severity([ep.get("severity") for ep in linked])
            store.update_incident(conn, inc_id, updated_at=stamp,
                                  blast_radius_json=radius, severity=severity)
            for ep in eps_root:
                store.link_episode(conn, inc_id, ep["id"], "root", stamp)
            for ep in symptoms:
                store.link_episode(conn, inc_id, ep["id"], "symptom", stamp)
            view = IncidentView(
                incident_id=inc_id, root_cause=root, root_node=node, t0=inc["t0"],
                severity=severity, blast_radius=radius,
                alerts=sorted({_alert_name(ep) for ep in linked}),
                keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in linked],
                episode_ids=[ep["id"] for ep in linked],
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                stored_flapping=inc["flapping"],
            )
            views[inc_id] = view
            claimed.add(inc_id)
            return view

        for root in roots:
            if root in waiting:
                log.info("%s: triệu chứng của gốc vừa khôi phục, chờ ân hạn %.0fs trước khi mở sự cố riêng",
                         root, max(self._grace[ep["id"]] for ep in by_node[root]) - now)
                continue
            impact = attribution.incident(root)
            radius = {k: v for k, v in impact.items() if k != "root_cause"}
            affected = {n for n, _ in attribution.impact[root]}
            watched = {child for src, child in self.dag.observations if src == root}
            eps_root = by_node.get(root, [])
            symptoms = [ep for n in sorted(affected | watched) for ep in by_node.get(n, [])]
            symptoms += [ep for n in sorted(anomalies) if anomaly_home.get(n) == root
                         for ep in anomalies[n]]
            t0 = format_time(min(parse_time(ep["starts_at"]) for ep in eps_root))
            relocated_from = None
            inc = by_root.get(root)
            if inc is None:
                below = affected | descendants(self.dag, root)
                for cand in sorted(open_incs.values(), key=lambda i: i["id"]):
                    if (cand["id"] in claimed or cand["root_cause"] in root_set
                            or cand["root_cause"] not in below or cand["root_locked_at"] is not None):
                        continue
                    if store.relocate_root(conn, cand["id"], root, t0, stamp):
                        log.info("sự cố #%s: dời gốc %s -> %s (chưa chốt root_locked_at)",
                                 cand["id"], cand["root_cause"], root)
                        relocated_from = cand["root_cause"]
                        self._clocks.pop(cand["id"], None)
                        inc = cand
                        break
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, t0, stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, root, eps_root, symptoms, radius, t0)
            view.created = inc_id in created
            view.relocated_from = relocated_from

        for node in sorted(anomalies):
            if node in anomaly_home:
                continue
            root = ANOMALY_PREFIX + node
            eps = anomalies[node]
            if waiting_out_grace(root, eps):
                continue  # was a symptom of a root that just recovered: recovery stagger
            t0 = format_time(min(parse_time(ep["starts_at"]) for ep in eps))
            inc = by_root.get(root)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, t0, stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, None, eps, [], {}, t0)
            view.created = inc_id in created

        for ep in standalone:
            root = f"alert:{ep['fingerprint']}"
            inc = by_root.get(root)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, ep["starts_at"], stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, None, [ep], [], {}, ep["starts_at"])
            view.created = inc_id in created

        # Open incidents whose root is no longer a root.
        for inc in open_incs.values():
            if inc["id"] in claimed:
                continue
            root = inc["root_cause"]
            still_abnormal = root in obs and obs[root] != UP
            owner = next((v.incident_id for v in views.values()
                          if v.root_node and root in descendants(self.dag, v.root_node)), None)
            if still_abnormal and owner is None:
                continue
            if still_abnormal and inc["root_locked_at"] is not None:
                continue  # locked: its root stays, even though it now sits under another root
            # ENG-04: an incident whose alerts still fire under another incident
            # (new dag_version, re-rooting) is replaced, not RESOLVED.
            successor = None
            if not still_abnormal:
                live = {eid for eid, _ in store.episodes_of_incident(conn, inc["id"])} & firing_ids
                successor = next((v for v in views.values()
                                  if v.incident_id != inc["id"] and v.status == "open"
                                  and live & set(v.episode_ids)), None)
            store.resolve_incident(conn, inc["id"], stamp)
            self._clocks.pop(inc["id"], None)
            view = IncidentView(
                incident_id=inc["id"], root_cause=root,
                root_node=root if root in self.dag.nodes else None, t0=inc["t0"],
                status="resolved", severity=inc["severity"] or "warning",
                blast_radius=inc["blast_radius"] or {},
                alerts=sorted({_alert_name(ep) for ep in store.linked_episodes(conn, inc["id"])}),
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                stored_flapping=inc["flapping"],
                merged_into=owner if still_abnormal else None,
                superseded_by=successor.incident_id if successor else None,
                superseded_root=successor.root_cause if successor else "",
            )
            views[inc["id"]] = view
        return list(views.values()), created

    # -- 3. TTL Forecaster -----------------------------------------------------------------

    def _forecast(self, views) -> None:
        """Fill TTLs of AT_RISK nodes. Never raises and never triggers Fail-Open."""
        try:
            buffering = [n for n, s in self._obs.items() if isinstance(s, Buffering)]
            if not buffering:
                return
            ttl_obs = dict(self._obs)
            for node in buffering:
                try:
                    ttl_obs[node] = Buffering(self.forecaster.ttl_for(self.dag.nodes[node]))
                except Exception as exc:
                    log.warning("TTL của %s lỗi, báo TTL = ?: %s", node, exc)
                    ttl_obs[node] = Buffering(None)
            verdicts = evaluate(self.dag, ttl_obs)
            for view in views:
                if view.status != "open":
                    continue
                view.ttl = {n: format_ttl(verdicts[n].ttl) for n in view.blast_radius.get("at_risk", [])}
                if view.root_node in buffering and self.dag.nodes[view.root_node].ttl_query:
                    view.root_ttl = format_ttl(ttl_obs[view.root_node].ttl)
        except Exception as exc:
            log.warning("TTL Forecaster bỏ qua vòng này (TTL = ?): %s", exc)

    # -- 4. Flap Dampener ---------------------------------------------------------------------

    def _dampen(self, conn, views, batch, created, now) -> None:
        for alert in batch:
            self.flap.record(f"fp:{alert['fingerprint']}", alert["status"], now)
        for view in views:
            key = f"root:{view.root_cause}"
            if view.incident_id in created:
                self.flap.record(key, "firing", now)
            elif view.status == "resolved":
                self.flap.record(key, "resolved", now)
            flapping = self.flap.is_flapping(key, now) or any(
                self.flap.is_flapping(f"fp:{fp}", now) for fp, _ in view.keys)
            view.flapping = flapping
            if flapping != view.stored_flapping:
                store.update_incident(conn, view.incident_id, updated_at=format_time(now), flapping=flapping)
                view.stored_flapping = flapping

    # -- 5. Notifier ----------------------------------------------------------------------------

    def _notify(self, conn, views, adopt, strict: bool = False) -> None:
        """Step 5. A Telegram error skips that card (retried later) unless ``strict``
        (WAL replay), where it aborts so the WAL is kept."""
        for view in sorted(views, key=lambda v: v.incident_id):
            # Oldest Fail-Open message first: it becomes the card, later ones are merged into it.
            offered = sorted(dict.fromkeys(adopt[k] for k in view.keys if k in adopt),
                             key=lambda m: (not is_telegram_id(m), int(m) if is_telegram_id(m) else 0))
            reuse = None
            if view.created and view.flapping:
                reuse = self._last_incident_of_root.get(view.root_cause)
            try:
                if view.status == "resolved" and self.notifier.card(conn, view.incident_id) is None:
                    continue  # never carded (opened and closed between two rounds): nothing to edit
                self.notifier.publish(conn, view.incident_id, view.text(), view.severity,
                                      adopt=offered, reuse_from=reuse,
                                      resolved=view.status == "resolved", kind=view.kind)
            except TelegramError as exc:
                # Not a database failure: no Fail-Open. The card is sent by a later round.
                self.metrics.inc_telegram_error()
                log.warning("Telegram lỗi khi gửi thẻ sự cố #%s, thử lại ở vòng sau: %s",
                            view.incident_id, exc)
                if strict:
                    raise
                continue
            message_id = self.notifier.message_of(view.incident_id)
            # Extra Fail-Open messages of the same incident point to the card.
            for extra in dict.fromkeys(offered):
                if (not extra or extra == message_id or extra in self._merged_messages
                        or not is_telegram_id(extra)):
                    continue
                try:
                    self.notifier.edit_message(extra, f"↪ Đã gộp vào sự cố #{view.incident_id} "
                                                      f"({view.root_cause}).")
                    self._merged_messages.add(extra)
                except Exception as exc:
                    log.warning("không sửa được tin Fail-Open %s: %s", extra, exc)
            if message_id:
                for key in view.keys:
                    self._card_of_key[key] = message_id
            if view.status == "open":
                self._last_incident_of_root[view.root_cause] = view.incident_id

    # -- Watermark (side channel, never in front of the Notifier) --------------------------

    def _incident_clock(self, inc: dict) -> IncidentClock:
        clock = self._clocks.get(inc["id"])
        if clock is None:
            t0 = parse_time(inc["t0"])
            root = inc["root_cause"]
            if root in self.dag.nodes:
                clock = IncidentClock.for_root(self.dag, root, t0, self.watermarks)
                clock.sources = (clock.sources & self.active_sources) or {PROMETHEUS}
                clock._timeout = min(MAX_TIMEOUT, 2 * max(self.watermarks.lag(s) for s in clock.sources))
            else:
                lag = self.watermarks.lag(PROMETHEUS)
                clock = IncidentClock(t0=t0, sources={PROMETHEUS}, _timeout=min(MAX_TIMEOUT, 2 * lag))
            if inc["root_locked_at"]:
                clock.root_locked_at = parse_time(inc["root_locked_at"])
            if inc["impact_locked_at"]:
                clock.impact_locked_at = parse_time(inc["impact_locked_at"])
            clock.stabilized_by_timeout = bool(inc["stabilized_by_timeout"])
            self._clocks[inc["id"]] = clock
        return clock

    def _watermark(self, conn, views, now) -> None:
        """Move the lock fields of open incidents; re-render the cards that changed."""
        try:
            changed = []
            for view in views:
                if view.status != "open":
                    continue
                inc = store.get_incident(conn, view.incident_id)
                if inc is None or inc["status"] != "open":
                    continue
                clock = self._incident_clock(inc)
                before = (clock.root_locked_at, clock.impact_locked_at, clock.stabilized_by_timeout)
                lock = clock.check(self.watermarks, now)
                after = (clock.root_locked_at, clock.impact_locked_at, clock.stabilized_by_timeout)
                if before == after:
                    continue
                fields = {"stabilized_by_timeout": clock.stabilized_by_timeout}
                if clock.root_locked_at is not None and before[0] is None:
                    fields["root_locked_at"] = format_time(clock.root_locked_at)
                if clock.impact_locked_at is not None and before[1] is None:
                    fields["impact_locked_at"] = format_time(clock.impact_locked_at)
                store.update_incident(conn, view.incident_id, updated_at=format_time(now), **fields)
                view.root_locked = lock.root_locked
                view.impact_locked = lock.impact_locked
                view.stabilized_by_timeout = lock.stabilized_by_timeout
                changed.append(view)
            for view in changed:
                self.notifier.publish(conn, view.incident_id, view.text(), view.severity,
                                      resolved=view.status == "resolved", kind=view.kind)
        except Exception as exc:
            # Alerts are already out: a watermark failure is retried on the next tick.
            log.warning("watermark chưa cập nhật được: %s: %s", type(exc).__name__, exc)


def _default_wal(db_target: str) -> str:
    if store.is_postgres(db_target):
        return "failopen.wal"
    return str(pathlib.Path(db_target).with_name("failopen.wal"))


# ---------------------------------------------------------------------------
# HTTP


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
        if self.path != "/alerts":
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

        try:
            group_key, alerts, truncated = parse_payload_with_meta(self.rfile.read(length))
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
            # 5xx makes Alertmanager resend; Fail-Open already delivered the alert once.
            self._reply(code, {"error": "không ghi được CSDL", "failopen": True, "outcomes": outcomes})
            return
        self._reply(200, {"accepted": len(alerts), "outcomes": outcomes})
        engine.maybe_recover()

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
        # Start anyway: alerts go Fail-Open until the database answers.
        METRICS.inc_db_error()
        log.error("chưa khởi tạo được CSDL, Engine chạy Fail-Open tới khi CSDL sống lại: %s", exc)

    engine = Engine.from_env(db_target, metrics=METRICS)
    server = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    server.db_path = db_target
    server.metrics = METRICS
    server.engine = engine

    threading.Thread(target=engine.reconciler.startup, name="reconciler", daemon=True).start()
    ticker = engine.start_ticker()

    def _handle_signal(signum, _frame):
        log.info("nhận tín hiệu %s, đang dừng webhook an toàn...", signum)
        ticker.set()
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
