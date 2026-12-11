import json
import logging
import math
import os
import pathlib
import sqlite3
import threading
import time
from dataclasses import dataclass, field

from core.clock import RealClock, format_time, parse_time
from core.correlator import DOWN, UNKNOWN, UP, Buffering, attribute, evaluate, format_ttl
from core.dag import Dag, load_json as load_dag_json
from core.watermark import (
    DEFAULT_LAGS, MAX_TIMEOUT, PROMETHEUS, IncidentClock, Watermarks, descendants, source_of,
)
from delivery.metrics import METRICS
from delivery.notifier import (
    CHANNEL, LogOnlyTelegram, Notifier, NotifierStoreError, RateLimitedTelegram, TelegramClient,
    TelegramError, log_telegram_error, render_card,
)
from delivery.payload import normalize_alert
from storage import store
from storage.reconciler import Reconciler

log = logging.getLogger("webhook")


# ---------------------------------------------------------------------------
# Correlation & Blast Radius Engine (spec v12, section 3).
#
#   1. Ingest       -> episodes / events
#   2. Correlator   -> evaluate / attribute, incidents,
#                      incident_episodes
#   3. TTL          -> annotation ttl_seconds of the buffering alert (CLN-04);
#                      missing or not a number gives "TTL = ?"
#   4. Notifier     -> Telegram, sent at once, then edited in place
#
# CLN-01: no flap step. Prometheus' keep_firing_for holds a flapping alert
# firing at the source, so it never opens and closes incidents in a loop.
#
# The watermark is not a stage: it runs after the Notifier and only moves the
# lock fields of incidents (root_locked_at, impact_locked_at,
# stabilized_by_timeout). Until root_locked_at is set, the Correlator may move
# an incident to an earlier root cause while keeping its id and its card.
#
# CLN-02: a failure in Ingest, Correlator or Notifier answers HTTP 500,
# so Alertmanager resends the batch. While the Engine is down, Prometheus'
# EngineFailOpenRelay sends the raw alerts to Telegram (telegram-direct).
# engine_last_processed_timestamp_seconds is set before any of them.

WATCHDOG = "Watchdog"
STATE_LABEL = "moni_state"   # down (default) | buffering | unknown | anomaly
# moni_state: anomaly marks a symptom that is not an outage (high CPU, memory,
# disk, SLO burn, z-score anomalies). It never becomes obs(v): it does not
# propagate through the DAG and has no blast radius. It joins an open incident
# whose branch covers its node, or else gets an anomaly card of its own.
ANOMALY = "anomaly"
ANOMALY_PREFIX = "anomaly:"
VALID_STATES = frozenset({"down", "buffering", "unknown", ANOMALY})
# Alert label -> DAG node, most specific first: a service alert lands on the
# service node, not on its machine. A value only matches a node id or alias.
NODE_LABELS = ("node", "service", "container_label_com_docker_compose_service", "host")
# Out-of-band telemetry paths that do not traverse an observation tunnel
# (e.g. vpn-tunnel). Episodes without a path label are conservatively treated
# as traversing the downed observation channel.
OUT_OF_BAND_PATHS = frozenset({"public", "public_api"})
SEVERITY_ORDER = ("info", "warning", "critical")
# Alerts about the Engine itself: Alertmanager sends them straight to Telegram
# (telegram-direct). They never become incident cards.
# L12: AlertmanagerNotificationFailed is about the path to the Engine: telegram-direct only.
BYPASS_ALERTS = frozenset({"EngineDown", "EngineLagging", "EngineFailOpenRelay", "EngineTelegramSendFailing",
                           "AlertmanagerNotificationFailed"})
# Recovery stagger: when a root recovers, its former symptoms may still fire
# until Prometheus' next scrape/evaluation. They get this long before they may
# open an incident of their own (no 4-second ghost cards).
RECOVERY_GRACE = 30.0

# ENG-07: once the root of a locked DOWN incident is healthy again, the incident
# stays open ("recovering") while its consequences fade, at most this long
# (MONI_RECOVERY_HOLD). Basis: Đ, set provisionally until the benchmark has
# measured how long the tail lasts.
RECOVERY_HOLD = 900.0
# ENG-01: maximum time gap (seconds) within which a child anomaly starting after
# an ancestor's open anomaly on the DAG is folded as a symptom into the ancestor's card.
ANOMALY_CHAIN_WINDOW = 180.0
# ENG-01: tolerated skew (seconds) for a child anomaly that crosses its threshold
# slightly *before* its ancestor (same `for:`, ~2 evaluation intervals of 15 s).
# Within -ANOMALY_CHAIN_SKEW <= dt <= 0 the child is still folded; if the child
# already opened its own (not yet root-locked) card, that card is relocated to
# the ancestor's root in place, so the result stays one card.
ANOMALY_CHAIN_SKEW = 30.0
# ENG-09: a UPS that runs out of battery stops matching UpsOnBattery at once,
# while UpsOutputLost needs its own `for: 30s` (+ one evaluation, + the resolve
# riding Alertmanager's group_interval). Inside that gap the root has no firing
# episode at all. A root whose last root episode was `buffering` and resolved
# less than this long ago is therefore held as still buffering: the incident
# and its card stay put and are upgraded in place when the down alert lands.
# A genuine return to mains costs this much delay on the RESOLVED card.
BUFFERING_HOLD = 90.0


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
    ttl: dict = field(default_factory=dict)
    ttl_seconds: dict = field(default_factory=dict)   # AT_RISK node -> seconds (None = TTL = ?)
    root_ttl: str | None = None
    root_locked: bool = False
    impact_locked: bool = False
    stabilized_by_timeout: bool = False
    dag_version: str = ""
    simulated: tuple = ()   # CLN-06: simulated DAG nodes, shown as "(mô phỏng)" on the card
    recovering_since: str | None = None   # ENG-07
    consequences: list = field(default_factory=list)   # ENG-07: still firing while recovering
    residual: list = field(default_factory=list)       # ENG-07: still firing when the hold ran out
    closed_at: str | None = None

    @property
    def kind(self) -> str:
        return ANOMALY if self.root_cause.startswith(ANOMALY_PREFIX) else "incident"

    def card(self) -> dict:
        return {
            "kind": self.kind,
            "incident_id": self.incident_id, "root_cause": self.root_cause,
            "status": self.status, "severity": self.severity,
            "blast_radius": self.blast_radius, "alerts": self.alerts,
            "ttl": self.ttl, "root_ttl": self.root_ttl,
            "root_locked": self.root_locked, "impact_locked": self.impact_locked,
            "stabilized_by_timeout": self.stabilized_by_timeout,
            "t0": self.t0, "dag_version": self.dag_version,
            "simulated": list(self.simulated),
            "recovering_since": self.recovering_since,
            "consequences": list(self.consequences),
            "residual": list(self.residual),
            "closed_at": self.closed_at,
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
    """Errors of the database itself (counted in moni_engine_db_errors_total)."""
    if isinstance(exc, (NotifierStoreError, store.StoreError, sqlite3.Error)):
        return True
    psycopg = getattr(store, "psycopg", None)
    return psycopg is not None and isinstance(exc, psycopg.Error)


def _alert_name(ep: dict) -> str:
    """``Alert@service``, else ``Alert@host``: two services on one host stay apart.

    L7: a container-level alert (cAdvisor, Compose service label) without a service
    label reads ``Alert@host/<compose service>``, so the card says which container."""
    where = ep.get("service") or ep.get("host")
    container = (ep.get("labels") or {}).get("container_label_com_docker_compose_service")
    if container and not ep.get("service") and ep.get("host"):
        where = f"{ep['host']}/{container}"
    return f"{ep['alertname']}@{where}" if where else ep["alertname"]



TTL_ANNOTATION = "ttl_seconds"


def _ttl_of(episodes: list, now: float) -> tuple:
    """(seconds left, has_annotation) of a buffering node (CLN-04).

    Prometheus puts the reserve in the alert's ``ttl_seconds`` annotation;
    Alertmanager resends it only every repeat_interval, so the time since the
    payload was received is taken off. Missing or not a number: None (TTL = ?).
    """
    left, seen = [], False
    for ep in episodes:
        if (ep["labels"].get(STATE_LABEL) or "").lower() != "buffering":
            continue
        raw = (ep.get("annotations") or {}).get(TTL_ANNOTATION)
        if raw is None:
            continue
        seen = True
        try:
            value = float(str(raw).strip())
            received = parse_time(ep.get("last_received_at") or ep["starts_at"])
        except (TypeError, ValueError):
            continue
        if math.isfinite(value):
            left.append(max(0.0, value - max(0.0, now - received)))
    return (min(left) if left else None), seen

class Engine:
    def __init__(self, db_target, clock=None, dag=None, notifier=None,
                 watermarks=None,
                 metrics=None, recovery_grace=RECOVERY_GRACE,
                 active_sources=None, buffering_hold=BUFFERING_HOLD,
                 anomaly_chain_window=ANOMALY_CHAIN_WINDOW,
                 anomaly_chain_skew=ANOMALY_CHAIN_SKEW,
                 recovery_hold=RECOVERY_HOLD):
        self.db_target = db_target
        self.clock = clock or RealClock()
        self.dag = dag or _empty_dag()
        telegram = RateLimitedTelegram(LogOnlyTelegram(), self.clock)
        self.notifier = notifier or Notifier(telegram, "local", self.clock)
        lags = dict(DEFAULT_LAGS)
        for node in self.dag.nodes.values():
            lags.setdefault(source_of(node), DEFAULT_LAGS[PROMETHEUS])
        self.watermarks = watermarks or Watermarks(lags)
        self.metrics = metrics or METRICS
        self.recovery_grace = float(recovery_grace)
        self.buffering_hold = float(buffering_hold)
        self.anomaly_chain_window = float(anomaly_chain_window)
        self.anomaly_chain_skew = float(anomaly_chain_skew)
        self.recovery_hold = float(recovery_hold)
        self._residual_seen: set[int] = set()   # residual episodes already counted
        # Telemetry sources actually deployed (ENGINE_SOURCES). A source of the
        # topology that nothing scrapes yet (oob without any out-of-band targets)
        # never reports, so a watermark waiting for it could only end
        # by timeout. It is left out of S(I) until it is deployed.
        # None (tests, library use) keeps every source of the spec.
        self.active_sources = (set(DEFAULT_LAGS) if active_sources is None
                               else set(active_sources) | {PROMETHEUS})
        self.reconciler = None

        self._lock = threading.RLock()
        self._unknown: set[str] = set()              # fingerprints forced to UNKNOWN
        self._unmapped_warned: set[str] = set()      # service labels already logged as not in the DAG
        self._clocks: dict[int, IncidentClock] = {}  # incident_id -> watermark clock
        self._grace: dict[int, float] = {}           # episode id -> no own incident before this time
        self._reopened: dict[int, list] = {}         # ENG-10: incident id -> "alertname@node" that reopened it
        self._dag_saved = False
        self._hydrated = False
        self._last_watchdog_at: float | None = None
        self._obs: dict = {}
        self._ttl: dict = {}     # buffering node -> (seconds left or None, has ttl_seconds)
        self._try_hydrate()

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

        token = ""
        token_file = os.environ.get("TELEGRAM_BOT_TOKEN_FILE", "")
        if token_file and pathlib.Path(token_file).exists():
            token = pathlib.Path(token_file).read_text(encoding="utf-8").strip()
        elif os.environ.get("TELEGRAM_BOT_TOKEN", ""):
            log.warning(
                "SEC-05: TELEGRAM_BOT_TOKEN truyền qua biến môi trường sẽ bị xoá ở bản sau "
                "(lộ qua docker inspect); hãy chuyển sang TELEGRAM_BOT_TOKEN_FILE"
            )
            token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        if token.startswith("000000000:"):
            token = ""
        chat_id = os.environ.get("TELEGRAM_CHAT_ID", "")
        if token and chat_id:
            client = TelegramClient(token, os.environ.get("TELEGRAM_API_URL", "https://api.telegram.org"))
        else:
            log.warning("chưa cấu hình TELEGRAM_BOT_TOKEN(_FILE) và TELEGRAM_CHAT_ID: chỉ ghi log thay vì gửi")
            client, chat_id = LogOnlyTelegram(), chat_id or "local"
        telegram = RateLimitedTelegram(client, clock)
        notifier = Notifier(telegram, chat_id, clock)
        prometheus = os.environ.get("PROMETHEUS_URL", "")
        active = {s.strip() for s in os.environ.get("ENGINE_SOURCES", PROMETHEUS).split(",") if s.strip()}
        unknown = active - set(DEFAULT_LAGS)
        if unknown:
            log.warning("ENGINE_SOURCES có nguồn không biết, bỏ qua: %s", ", ".join(sorted(unknown)))
        log.info("watermark chờ các nguồn: %s", ", ".join(sorted(active & set(DEFAULT_LAGS) | {PROMETHEUS})))
        try:
            recovery_hold = float(os.environ.get("MONI_RECOVERY_HOLD", "") or RECOVERY_HOLD)
        except ValueError:
            log.warning("MONI_RECOVERY_HOLD không phải số, dùng mặc định %.0fs", RECOVERY_HOLD)
            recovery_hold = RECOVERY_HOLD
        engine = cls(db_target, clock=clock, dag=dag, notifier=notifier,
                     metrics=metrics, recovery_hold=recovery_hold,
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
        """DAG node an alert is about, or None.

        An alert that names a ``service`` is about that service. When the name is
        not in the DAG (stale alert, rule with a typo), it is NOT pinned on its
        ``host``: that turned one service's failure into "the whole machine is
        DOWN" with every sibling service IMPACTED. Such an alert gets its own
        "topology mismatch" card (root ``alert:<fingerprint>``) instead.
        """
        node = self.dag.resolve(labels.get("node"))
        if node is not None:
            return node
        service = labels.get("service")
        if isinstance(service, str) and service.strip():
            node = self.dag.resolve(service)
            if node is None and service not in self._unmapped_warned:
                self._unmapped_warned.add(service)
                log.warning("service=%r (alertname=%s, host=%s) không có trong DAG %s: không quy về host, "
                            "mở thẻ riêng 'không khớp topology'. Kiểm tra rule hoặc inventory.",
                            service, labels.get("alertname"), labels.get("host"), self.dag.version)
            return node
        for name in NODE_LABELS:
            node = self.dag.resolve(labels.get(name))
            if node is not None:
                return node
        return None

    def _source(self, node: str | None) -> str:
        return source_of(self.dag.nodes[node]) if node else PROMETHEUS

    # -- state hydration from DB -----------------------------------------------------

    def _try_hydrate(self) -> bool:
        with self._lock:
            if self._hydrated:
                return True
            if not store.is_postgres(self.db_target) and not pathlib.Path(self.db_target).exists():
                return False
            try:
                conn = self.connect()
            except Exception as exc:
                log.warning("chưa nạp được trạng thái Engine từ CSDL lúc khởi động: %s", exc)
                return False
            try:
                self._hydrate(conn)
            except Exception as exc:
                log.warning("lỗi khi nạp trạng thái Engine từ CSDL: %s", exc)
                return False
            finally:
                conn.close()
            return True

    def _ensure_hydrated(self, conn) -> None:
        if not self._hydrated:
            self._hydrate(conn)

    def _hydrate(self, conn) -> None:
        """Rebuild all in-memory Engine caches from PostgreSQL / SQLite."""
        now = self.clock.now()

        # 1. Watermarks: event-time MAX(starts_at / ends_at) grouped by telemetry source.
        max_by_source: dict[str, float] = {}
        for row in store.episode_watermark_rows(conn):
            if row["alertname"] in BYPASS_ALERTS or row["alertname"] == WATCHDOG:
                continue
            stamp = row["ends_at"] if row["status"] == "resolved" and row["ends_at"] else row["starts_at"]
            if not stamp:
                continue
            try:
                ts = parse_time(stamp)
            except (TypeError, ValueError):
                continue
            src = self._source(self.node_of(row["labels"]))
            if src not in max_by_source or ts > max_by_source[src]:
                max_by_source[src] = ts
        for src, ts in max_by_source.items():
            self.watermarks.observe(src, ts)

        wd_stamp = store.get_meta(conn, "watchdog_prometheus_at")
        if wd_stamp:
            try:
                wd_ts = parse_time(wd_stamp)
                self._last_watchdog_at = wd_ts
                if now - wd_ts <= 300.0:
                    self.watermarks.set_alive(PROMETHEUS, True)
            except (TypeError, ValueError):
                pass

        # 2. Recovery grace: symptom episodes joined with recently resolved incidents.
        cutoff_iso = format_time(now - self.recovery_grace)
        for ep_id, resolved_at in store.active_symptom_graces(conn, cutoff_iso):
            try:
                until = parse_time(resolved_at) + self.recovery_grace
            except (TypeError, ValueError):
                continue
            if until > now:
                self._grace.setdefault(ep_id, until)

        # 3. Forced-UNKNOWN fingerprints from Reconciler.close_stale.
        self._unknown.update(store.forced_unknown_fingerprints(conn))

        # 4. Notifier cards and pending coalesced edits.
        self.notifier.restore(store.all_notifications_state(conn, CHANNEL))

        self._hydrated = True

    # -- entry points ----------------------------------------------------------------

    def process(self, group_key, alerts):
        """Run one Alertmanager notification through the pipeline.

        Returns (outcomes, http_code). Any failure but Telegram's answers 500:
        Alertmanager resends the batch, nothing is sent from here (CLN-02).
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
            self._watchdog(watchdogs, now)
        if not work:
            return outcomes, 200
        batch = [alert for _, alert in work]

        deferred_sends: list = []
        with self._lock:
            stage = "ingest"
            try:
                conn = self.connect()
                try:
                    self._ensure_hydrated(conn)
                    recorded = self._ingest(conn, group_key, batch, now)            # 1
                    for (index, _), outcome in zip(work, recorded):
                        outcomes[index] = outcome
                    stage = "correlator"
                    views, created = self._correlate(conn, now)                       # 2
                    self._forecast(views)                                              # 3
                    self._store_ttl(conn, views, now)
                    stage = "notifier"
                    self._notify(conn, views, deferred_sends)                          # 4
                    self._watermark(conn, views, now, deferred_sends)   # side channel, after the Notifier
                finally:
                    conn.close()
                self.metrics.set_ready(True)
            except Exception as exc:
                if isinstance(exc, TelegramError):
                    # Telegram, not the database: the episode is stored, the card is retried by tick().
                    self.metrics.inc_telegram_error(exc.reason)
                    log_telegram_error(f"(bước {stage})", exc)
                    return outcomes, 200
                if is_db_error(exc):
                    self.metrics.inc_db_error()
                    self.metrics.set_ready(False)
                log.error("Engine lỗi ở bước %s (%s: %s), trả 500 để Alertmanager gửi lại",
                          stage, type(exc).__name__, exc)
                return outcomes, 500
        try:
            self.notifier.deliver_deferred(deferred_sends, self.connect, self.metrics)
        except Exception as exc:
            if is_db_error(exc) or isinstance(exc, NotifierStoreError):
                self.metrics.inc_db_error()
                self.metrics.set_ready(False)
            log.error("Engine lỗi khi lưu thẻ sau gửi (%s: %s), trả 500 để Alertmanager gửi lại",
                      type(exc).__name__, exc)
            return outcomes, 500
        return outcomes, 200

    def refresh(self) -> bool:
        """Steps 2-4 and the watermark without new alerts (timer, reconciler).

        A failure here is only logged: there is no alert to deliver.
        """
        deferred_sends: list = []
        with self._lock:
            now = self.clock.now()
            try:
                conn = self.connect()
                try:
                    self._ensure_hydrated(conn)
                    views, created = self._correlate(conn, now)
                    self._forecast(views)
                    self._store_ttl(conn, views, now)
                    self._notify(conn, views, deferred_sends)
                    self._watermark(conn, views, now, deferred_sends)
                finally:
                    conn.close()
                self.metrics.set_ready(True)
            except Exception as exc:
                if is_db_error(exc):
                    self.metrics.inc_db_error()
                    self.metrics.set_ready(False)
                log.warning("refresh không chạy được: %s: %s", type(exc).__name__, exc)
                return False
        try:
            self.notifier.deliver_deferred(deferred_sends, self.connect, self.metrics)
        except Exception as exc:
            if is_db_error(exc) or isinstance(exc, NotifierStoreError):
                self.metrics.inc_db_error()
                self.metrics.set_ready(False)
            log.warning("chưa lưu được thẻ sau gửi: %s: %s", type(exc).__name__, exc)
        return True

    def tick(self) -> None:
        """One timer round: due edits, refresh, due edits again."""
        self._try_hydrate()
        self.notifier.flush(self.connect)
        self.refresh()
        self.notifier.flush(self.connect)

    def mark_unknown(self, fingerprints) -> None:
        fps = [str(fp) for fp in fingerprints if fp]
        if not fps:
            return
        with self._lock:
            self._unknown.update(fps)
            try:
                conn = self.connect()
                try:
                    self._ensure_hydrated(conn)
                    store.set_forced_unknown(conn, fps)
                finally:
                    conn.close()
            except Exception as exc:
                log.warning("chưa ghi được cờ forced_unknown xuống CSDL: %s", exc)

    def start_ticker(self, interval: float = 1.0, refresh_every: float = 5.0):
        stop = threading.Event()

        def loop():
            last_refresh = 0.0
            while not stop.wait(interval):
                try:
                    self.notifier.flush(self.connect)
                    if time.monotonic() - last_refresh >= refresh_every:
                        last_refresh = time.monotonic()
                        self.refresh()
                except Exception:  # the timer must never die
                    log.exception("lỗi vòng hẹn giờ của Engine")

        threading.Thread(target=loop, name="engine-ticker", daemon=True).start()
        return stop

    # -- Watchdog (no database) ---------------------------------------------------

    def _watchdog(self, alerts, now) -> None:
        self.metrics.set_last_processed(now)
        self.watermarks.set_alive(PROMETHEUS, True)
        self._last_watchdog_at = now
        try:
            conn = self.connect()
            try:
                store.set_meta(conn, "watchdog_prometheus_at", format_time(now), format_time(now))
            finally:
                conn.close()
        except Exception:
            pass
        # CLN-03: "is VM1 alive" is Alertmanager's job (Watchdog -> deadman on
        # EC2), not the Engine's; nothing is forwarded from here.

    # -- 1. Ingest ---------------------------------------------------------------------

    @staticmethod
    def _check_state_label(alert: dict) -> None:
        raw = alert["labels"].get(STATE_LABEL)
        if raw is None or not str(raw).strip():
            log.warning(
                "cảnh báo thiếu nhãn %s, mặc định xử lý như down: alertname=%s fingerprint=%s",
                STATE_LABEL, alert.get("alertname"), alert.get("fingerprint"),
            )
            return
        if str(raw).strip().lower() not in VALID_STATES:
            log.warning(
                "cảnh báo có nhãn %s=%r không hợp lệ, mặc định xử lý như down: alertname=%s fingerprint=%s",
                STATE_LABEL, raw, alert.get("alertname"), alert.get("fingerprint"),
            )

    def _ingest(self, conn, group_key, alerts, now):
        outcomes = store.record_alerts(conn, group_key, alerts, received_at=format_time(now))
        for alert, outcome in zip(alerts, outcomes):
            if outcome in ("new", "late_firing", "resolved_without_firing"):
                self._check_state_label(alert)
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
        # An unmapped service is named as itself, never as its host (which may be a DAG node).
        return (labels.get("service") or labels.get("host") or labels.get("instance")
                or labels.get("alertname") or "unknown")

    def _anomaly_scope(self, root: str, affected: set) -> set:
        """Nodes whose anomalies belong with the incident of ``root``."""
        return {root} | affected | descendants(self.dag, root)

    def _observe(self, episodes: list, *, channel_down: bool = False):
        states = []
        for ep in episodes:
            if ep.get("forced_unknown") or ep["fingerprint"] in self._unknown:
                states.append(UNKNOWN)
                continue
            if channel_down:
                path = str(ep["labels"].get("path") or "").strip().lower()
                if path not in OUT_OF_BAND_PATHS:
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
        return state

    def _held_roots(self, conn, open_incs, obs, now) -> dict[str, list]:
        """ENG-09: roots of open incidents still inside their buffering hold.

        Returns root -> its (resolved) root episodes. Read from the database,
        so a restart inside the hold keeps it.
        """
        held: dict[str, list] = {}
        if self.buffering_hold <= 0:
            return held
        for inc in open_incs:
            root = inc["root_cause"]
            if root not in self.dag.nodes or root in obs or root in held:
                continue
            eps = store.root_episodes(conn, inc["id"])
            if not eps or any(ep["status"] != "resolved" or not ep["resolved_at"] for ep in eps):
                continue
            try:
                last = max(eps, key=lambda ep: parse_time(ep["resolved_at"]))
                since = now - parse_time(last["resolved_at"])
            except (TypeError, ValueError):
                continue
            if str(last["labels"].get(STATE_LABEL, "")).lower() == "buffering" and since < self.buffering_hold:
                held[root] = eps
        return held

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
        firing_by_id = {ep["id"]: ep for ep in episodes}
        # ENG-07: an anomaly left firing when its recovering incident ran out of hold
        # time never opens or joins a card until it resolves itself.
        residual = store.residual_episode_ids(conn)
        suppressed = {ep["id"] for ep in episodes if ep["id"] in residual and self._is_anomaly(ep)}
        self.metrics.inc_residual_suppressed(len(suppressed - self._residual_seen))
        self._residual_seen = suppressed
        episodes = [ep for ep in episodes if ep["id"] not in suppressed]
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

        obs = {node: self._observe(eps) for node, eps in by_node.items()}
        self._ttl = {node: _ttl_of(eps, now) for node, eps in by_node.items()
                     if isinstance(obs[node], Buffering)}
        # CLN-03: while an observation channel (e.g. vpn-tunnel) is DOWN, only
        # episodes traversing that channel (or lacking a path label) become
        # UNKNOWN; independent out-of-band paths (public, public_api) keep their state.
        for src, child in self.dag.observations:
            if obs.get(src) == DOWN and child in by_node:
                obs[child] = self._observe(by_node[child], channel_down=True)
                if not isinstance(obs[child], Buffering):
                    self._ttl.pop(child, None)
        open_incs = {inc["id"]: inc for inc in store.open_incidents(conn)}
        held = self._held_roots(conn, open_incs.values(), obs, now)
        for root in held:
            obs[root] = Buffering(None)
            log.info("%s: hết tín hiệu chạy pin, giữ sự cố tới %.0fs chờ tín hiệu sập (ENG-09)",
                     root, self.buffering_hold)
        self._obs = obs
        attribution = attribute(self.dag, obs)
        raw_roots = list(attribution.roots)
        raw_root_set = set(raw_roots)
        observer_folded_into: dict[str, str] = {}
        for r in raw_roots:
            if r in self._observers and obs.get(r) == UNKNOWN:
                watched_roots = sorted(child for src, child in self.dag.observations
                                       if src == r and child in raw_root_set)
                if watched_roots:
                    observer_folded_into[r] = watched_roots[0]
        # ...and such a blinded node belongs to the incident of the channel.
        blinded_into: dict[str, str] = {}
        for src, child in self.dag.observations:
            if (src in raw_root_set and obs.get(src) == DOWN
                    and child in raw_root_set and obs.get(child) == UNKNOWN):
                blinded_into.setdefault(child, src)
        roots = [r for r in raw_roots if r not in observer_folded_into and r not in blinded_into]
        root_set = set(roots)

        by_root = {inc["root_cause"]: inc for inc in open_incs.values()}
        views: dict[int, IncidentView] = {}
        created: set[int] = set()
        claimed: set[int] = set()

        # Recovery stagger. Done before the roots are opened: in this very round
        # a recovered root's symptoms already look like roots of their own.
        # ENG-01: anomaly cards never apply recovery stagger to chained child
        # anomalies so a child splits out immediately if its parent anomaly ends first.
        self._grace = {ep_id: until for ep_id, until in self._grace.items() if until > now}
        for inc in open_incs.values():
            if inc["root_cause"].startswith(ANOMALY_PREFIX):
                continue
            if inc["root_cause"] in obs and obs[inc["root_cause"]] != UP:
                continue  # root still abnormal
            # ENG-07: a recovering incident stays open; its grace runs from the recovery.
            until = (parse_time(inc["recovering_since"]) + self.recovery_grace
                     if inc.get("recovering_since") else now + self.recovery_grace)
            if until <= now:
                continue
            for ep_id, role in store.episodes_of_incident(conn, inc["id"]):
                if role == "symptom":
                    self._grace.setdefault(ep_id, until)

        def waiting_out_grace(key, eps) -> bool:
            """No incident yet and every episode still in its recovery grace."""
            return key not in by_root and bool(eps) and all(
                self._grace.get(ep["id"], 0.0) > now for ep in eps)

        waiting = {root for root in roots if waiting_out_grace(root, by_node.get(root, []))}

        # ENG-07: anomalies of an incident in its recovery phase. An episode already
        # linked to it stays there; a new one (from recovering_since - skew) on a node
        # of its scope (blast radius) joins it as a symptom, reopening it if it closed
        # early but is still inside the hold. Nodes under a live DOWN root are left to
        # that root.
        # ENG-10: on the root node itself only the same signal flapping (an alertname
        # the incident already holds) joins; a new signal there is a new incident.
        def scope_of(inc) -> set:
            radius = inc["blast_radius"] or {}
            nodes = {n for v in radius.values() if isinstance(v, list) for n in v}
            return self._anomaly_scope(inc["root_cause"], nodes)

        names_cache: dict[int, set] = {}

        def takes(inc, node, ep) -> bool:
            if node != inc["root_cause"]:
                return node in scope_of(inc)
            if inc["id"] not in names_cache:
                names_cache[inc["id"]] = {e["alertname"] for e in store.linked_episodes(conn, inc["id"])}
            return ep["alertname"] in names_cache[inc["id"]]

        # The transition round counts too: the root has just cleared and
        # recovering_since is only written at the end of this round, so "now" is its mark.
        recovering = {i: inc for i, inc in open_incs.items()
                      if inc["root_cause"] not in root_set and inc["root_cause"] in self.dag.nodes
                      and obs.get(inc["root_cause"], UP) == UP
                      and (inc.get("recovering_since") or inc["root_locked_at"] is not None)}
        recovery_mark = {i: (parse_time(inc["recovering_since"]) if inc.get("recovering_since") else now)
                         for i, inc in recovering.items()}
        reopenable = {inc["id"]: inc for inc in store.recently_recovered_incidents(
                          conn, format_time(now - self.recovery_hold))
                      if inc["dag_version"] == self.dag.version and inc["root_cause"] in self.dag.nodes
                      and inc["root_cause"] not in root_set}
        recovery_eps: dict[int, list] = {}
        if recovering or reopenable:
            owner_of: dict[int, int] = {}
            for inc_id in open_incs:
                for ep_id, _ in store.episodes_of_incident(conn, inc_id):
                    owner_of.setdefault(ep_id, inc_id)
            live_scope = set()
            for root in roots:
                if root not in waiting:
                    live_scope |= self._anomaly_scope(root, {n for n, _ in attribution.impact[root]})
            homes = list(recovering.values()) + list(reopenable.values())
            for node in list(anomalies):
                keep = []
                for ep in anomalies[node]:
                    owner = owner_of.get(ep["id"])
                    home = owner if owner in recovering else None
                    if owner is None and node not in live_scope:
                        started = parse_time(ep["starts_at"])
                        home = next((inc["id"] for inc in homes if takes(inc, node, ep)
                                     and started >= recovery_mark.get(inc["id"], parse_time(inc["recovering_since"] or stamp))
                                     - self.anomaly_chain_skew),
                                    None)
                    (keep if home is None else recovery_eps.setdefault(home, [])).append(ep)
                if keep:
                    anomalies[node] = keep
                else:
                    del anomalies[node]
            for inc_id in sorted(recovery_eps):
                if inc_id in reopenable:
                    store.reopen_incident(conn, inc_id, stamp)
                    log.info("sự cố #%s: mở lại trong thời gian giữ hồi phục để nhận hệ quả mới", inc_id)
                    # L4: ring only when the root itself comes back; a consequence on
                    # another node (an SLO tail) only edits the card.
                    root = open_incs.get(inc_id, {}).get("root_cause") or store.get_incident(conn, inc_id)["root_cause"]
                    on_root = sorted({f"{ep['alertname']}@{root}" for ep in recovery_eps[inc_id]
                                      if self.node_of(ep["labels"]) == root})
                    if on_root:
                        self._reopened[inc_id] = on_root
                    open_incs[inc_id] = store.get_incident(conn, inc_id)

        # ENG-05: an anomaly episode whose node lies in the branch of a DOWN root is
        # a symptom of that root when it is new (started at or after the DOWN
        # incident's t0 minus anomaly_chain_skew), even if its node has a card of
        # its own. An older episode stays in the open incident that already holds
        # it; with no such incident it joins the DOWN root only if its node has no
        # anomaly card. The first root (DAG walk order) whose branch covers the node wins.
        def root_t0(root) -> float | None:
            eps_root = by_node.get(root, [])
            if eps_root:
                return min(parse_time(ep["starts_at"]) for ep in eps_root)
            inc = by_root.get(root)
            return parse_time(inc["t0"]) if inc else None

        open_owner: dict[int, int] = {}
        links_at_start: dict[int, set] = {}
        for inc in open_incs.values():
            links_at_start[inc["id"]] = {ep_id for ep_id, _ in store.episodes_of_incident(conn, inc["id"])}
            for ep_id in links_at_start[inc["id"]]:
                open_owner.setdefault(ep_id, inc["id"])

        anomaly_home: dict[str, str] = {}
        home_eps: dict[str, list] = {}
        rem_anomalies: dict[str, list] = {}
        for node in sorted(anomalies):
            home = None
            for root in roots:
                if root in waiting:
                    continue  # skipped this round: the anomaly must not vanish with it
                affected = {n for n, _ in attribution.impact[root]}
                if node in self._anomaly_scope(root, affected):
                    home = root
                    break
            if home is None:
                rem_anomalies[node] = anomalies[node]
                continue
            t_home = root_t0(home)
            home_inc = by_root.get(home)
            has_card = ANOMALY_PREFIX + node in by_root
            to_home, stay = [], []
            for ep in anomalies[node]:
                owner = open_owner.get(ep["id"])
                new = t_home is None or parse_time(ep["starts_at"]) >= t_home - self.anomaly_chain_skew
                if new or (home_inc is not None and owner == home_inc["id"]):
                    to_home.append(ep)
                elif owner is None and not has_card:
                    to_home.append(ep)
                else:
                    stay.append(ep)
            if to_home:
                anomaly_home[node] = home
                home_eps[node] = to_home
            if stay:
                rem_anomalies[node] = stay

        # ENG-01: among anomalies not absorbed by a DOWN root, fold a child anomaly
        # as a symptom into an ancestor's open anomaly on the DAG when the ancestor
        # started before the child within self.anomaly_chain_window (default 180 s),
        # or after it by at most self.anomaly_chain_skew (default 30 s).
        anomaly_parent: dict[str, str] = {}
        anom_t0 = {
            n: min(parse_time(ep["starts_at"]) for ep in eps)
            for n, eps in rem_anomalies.items()
        }
        for node in self.dag.order:
            if node not in rem_anomalies:
                continue
            t_child = anom_t0[node]
            candidates = []
            for anc in self.dag.ancestors(node):
                if anc not in rem_anomalies:
                    continue
                t_anc = anom_t0[anc]
                dt = t_child - t_anc
                if 0.0 < dt <= self.anomaly_chain_window:
                    candidates.append((t_anc, anc))
                elif -self.anomaly_chain_skew <= dt <= 0.0:
                    # Child fired first (or together). Fold only if it has no card
                    # yet, or its card can be relocated to the ancestor in place
                    # (not root-locked, and the ancestor has no card of its own).
                    child_inc = by_root.get(ANOMALY_PREFIX + node)
                    if child_inc is None or (
                        child_inc["root_locked_at"] is None
                        and (ANOMALY_PREFIX + anc) not in by_root
                    ):
                        candidates.append((t_anc, anc))
            if candidates:
                _, best_anc = min(candidates)
                anomaly_parent[node] = anomaly_parent.get(best_anc, best_anc)

        def build(inc_id, root, node, eps_root, symptoms, radius, t0, held_eps=()):
            inc = store.get_incident(conn, inc_id)
            linked = list(eps_root) + list(symptoms)
            severity = _max_severity([ep.get("severity") for ep in linked]
                                     + ([inc["severity"]] if held_eps else []))
            store.update_incident(conn, inc_id, updated_at=stamp,
                                  blast_radius_json=radius, severity=severity)
            for ep, role in [(ep, "root") for ep in eps_root] + [(ep, "symptom") for ep in symptoms]:
                # ENG-05 invariant: an episode sits in at most one open incident.
                for other in store.open_incidents_of_episode(conn, ep["id"]):
                    if other != inc_id:
                        store.unlink_episode(conn, other, ep["id"])
                store.link_episode(conn, inc_id, ep["id"], role, stamp)
            view = IncidentView(
                incident_id=inc_id, root_cause=root, root_node=node, t0=inc["t0"],
                severity=severity, blast_radius=radius,
                alerts=sorted({_alert_name(ep) for ep in list(linked) + list(held_eps)}),
                keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in linked],
                episode_ids=[ep["id"] for ep in linked],
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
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
            if obs.get(root) == UNKNOWN:
                radius["unknown"] = sorted(set(radius.get("unknown", [])) | {root})
            blinded = {child for child, src in blinded_into.items() if src == root}
            if blinded:
                radius["unknown"] = sorted(set(radius.get("unknown", [])) | blinded)
            affected = {n for n, _ in attribution.impact[root]}
            watched = {child for src, child in self.dag.observations if src == root}
            watched_symptoms = watched - root_set
            folded_observers = {obs_node for obs_node, target in observer_folded_into.items() if target == root}
            eps_root = by_node.get(root, [])
            symptoms = [ep for n in sorted(affected | watched_symptoms | folded_observers)
                        for ep in by_node.get(n, [])]
            symptoms += [ep for n in sorted(home_eps) if anomaly_home[n] == root
                         for ep in home_eps[n]]
            if eps_root:
                t0 = format_time(min(parse_time(ep["starts_at"]) for ep in eps_root))
            else:  # held (ENG-09): only an open incident can be held
                t0 = by_root[root]["t0"]
            relocated_from = None
            inc = by_root.get(root)
            if inc is None:
                below = affected | descendants(self.dag, root) | watched | folded_observers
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
            if inc is not None and inc.get("recovering_since"):
                store.clear_recovering(conn, inc["id"], stamp)  # ENG-07: root failed again
                log.info("sự cố #%s: gốc %s lỗi lại trong lúc hồi phục", inc["id"], root)
            if inc is None:
                inc_id = store.open_incident(conn, root, self.dag.version, t0, stamp)
                created.add(inc_id)
            else:
                inc_id = inc["id"]
            view = build(inc_id, root, root, eps_root, symptoms, radius, t0,
                         held_eps=held.get(root, ()) if not eps_root else ())
            view.created = inc_id in created
            view.relocated_from = relocated_from

        for node in sorted(rem_anomalies):
            if node in anomaly_parent:
                continue
            root = ANOMALY_PREFIX + node
            eps = rem_anomalies[node]
            if waiting_out_grace(root, eps):
                continue  # was a symptom of a root that just recovered: recovery stagger
            chained_symptoms = [
                ep
                for child, parent in sorted(anomaly_parent.items())
                if parent == node
                for ep in rem_anomalies[child]
            ]
            t0 = format_time(min(parse_time(ep["starts_at"]) for ep in eps))
            inc = by_root.get(root)
            relocated_from = None
            if inc is None:
                # ENG-01 skew: a chained child that fired first already has a card;
                # move that card to this root instead of opening a second one.
                for child in sorted(c for c, p in anomaly_parent.items() if p == node):
                    cand = by_root.get(ANOMALY_PREFIX + child)
                    if (cand is None or cand["id"] in claimed
                            or cand["root_locked_at"] is not None):
                        continue
                    if store.relocate_root(conn, cand["id"], root, t0, stamp):
                        log.info("sự cố #%s: dời gốc anomaly %s -> %s (con sớm hơn cha)",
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
            view = build(inc_id, root, None, eps, chained_symptoms, {}, t0)
            view.created = inc_id in created
            view.relocated_from = relocated_from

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
            # ENG-04 (narrowed by ENG-07): only an incident of an older DAG version
            # is announced as replaced. Between anomaly cards or while recovering,
            # never.
            successor = None
            if not still_abnormal and inc["dag_version"] != self.dag.version:
                live = links_at_start.get(inc["id"], set()) & firing_ids
                successor = next((v for v in views.values()
                                  if v.incident_id != inc["id"] and v.status == "open"
                                  and live & set(v.episode_ids)), None)
            since = inc.get("recovering_since")
            residual_names: list = []
            if (not still_abnormal and successor is None and root in self.dag.nodes
                    and inc["dag_version"] == self.dag.version
                    and (inc["root_locked_at"] is not None or since)):
                # ENG-07: the root of a locked DOWN incident is healthy again.
                if not since:
                    since = stamp
                    store.mark_recovering(conn, inc["id"], since)
                    log.info("sự cố #%s: gốc %s đã ổn, chuyển sang hồi phục", inc["id"], root)
                for ep in recovery_eps.get(inc["id"], []):
                    for other in store.open_incidents_of_episode(conn, ep["id"]):
                        if other != inc["id"]:
                            store.unlink_episode(conn, other, ep["id"])
                    store.link_episode(conn, inc["id"], ep["id"], "symptom", stamp)
                live_eps = [firing_by_id[eid] for eid, _ in store.episodes_of_incident(conn, inc["id"])
                            if eid in firing_by_id]
                consequences = sorted({_alert_name(ep) for ep in live_eps})
                expired = now - parse_time(since) >= self.recovery_hold
                if live_eps and not expired:
                    views[inc["id"]] = IncidentView(
                        incident_id=inc["id"], root_cause=root, root_node=root, t0=inc["t0"],
                        severity=inc["severity"] or "warning", blast_radius=inc["blast_radius"] or {},
                        alerts=sorted({_alert_name(ep) for ep in store.linked_episodes(conn, inc["id"])}),
                        keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in live_eps],
                        episode_ids=[ep["id"] for ep in live_eps],
                        root_locked=inc["root_locked_at"] is not None,
                        impact_locked=inc["impact_locked_at"] is not None,
                        stabilized_by_timeout=inc["stabilized_by_timeout"],
                        dag_version=inc["dag_version"],
                        recovering_since=since, consequences=consequences,
                    )
                    claimed.add(inc["id"])
                    continue
                residual_names = consequences if expired else []
                if residual_names:
                    log.info("sự cố #%s: hết thời gian giữ hồi phục, hệ quả còn tự hết: %s",
                             inc["id"], ", ".join(residual_names))
            else:
                since = None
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
                merged_into=owner if still_abnormal else None,
                superseded_by=successor.incident_id if successor else None,
                superseded_root=successor.root_cause if successor else "",
                recovering_since=since, residual=residual_names, closed_at=stamp,
            )
            views[inc["id"]] = view
        simulated = tuple(sorted(nid for nid, node in self.dag.nodes.items() if node.simulated))
        for view in views.values():
            view.simulated = simulated
        self.metrics.set_recovering(sum(1 for v in views.values()
                                        if v.status == "open" and v.recovering_since))
        return list(views.values()), created

    # -- 3. TTL -----------------------------------------------------------------------------

    def _forecast(self, views) -> None:
        """Fill TTLs of AT_RISK nodes from the buffering alerts' ttl_seconds. Never raises."""
        try:
            buffering = [n for n, s in self._obs.items() if isinstance(s, Buffering)]
            if not buffering:
                return
            ttl_obs = dict(self._obs)
            reported = set()
            for node in buffering:
                ttl, has_annotation = self._ttl.get(node, (None, False))
                ttl_obs[node] = Buffering(ttl)
                if has_annotation:
                    reported.add(node)
            verdicts = evaluate(self.dag, ttl_obs)
            for view in views:
                if view.status != "open":
                    continue
                at_risk = view.blast_radius.get("at_risk", [])
                view.ttl = {n: format_ttl(verdicts[n].ttl) for n in at_risk}
                view.ttl_seconds = {n: verdicts[n].ttl for n in at_risk}
                if view.root_node in reported:
                    view.root_ttl = format_ttl(ttl_obs[view.root_node].ttl)
        except Exception as exc:
            log.warning("TTL bỏ qua vòng này (TTL = ?): %s", exc)

    def _store_ttl(self, conn, views, now) -> None:
        """Keep the latest AT_RISK TTLs in blast_radius_json (key at_risk_ttl,
        seconds, null = TTL = ?) for the incident dashboard (DSH-12). The four
        level lists are untouched, so cards and every other reader are unchanged."""
        for view in views:
            if view.status != "open" or not view.ttl_seconds:
                continue
            ttl = {n: None if s is None else int(round(s)) for n, s in sorted(view.ttl_seconds.items())}
            store.update_incident(conn, view.incident_id, updated_at=format_time(now),
                                  blast_radius_json={**view.blast_radius, "at_risk_ttl": ttl})

    # -- 4. Notifier ----------------------------------------------------------------------------

    def _notify(self, conn, views, deferred_sends: list | None = None) -> None:
        """Step 5. A Telegram error skips that card; a later round retries it."""
        for view in sorted(views, key=lambda v: v.incident_id):
            try:
                if view.status == "resolved" and self.notifier.card(conn, view.incident_id) is None:
                    continue  # never carded (opened and closed between two rounds): nothing to edit
                self.notifier.publish(conn, view.incident_id, view.text(), view.severity,
                                      resolved=view.status == "resolved", kind=view.kind,
                                      deferred_sends=deferred_sends)
                signals = self._reopened.pop(view.incident_id, None)
                if signals:
                    # ENG-10: Telegram does not ring on an edit; a reopen is a new alert.
                    self.notifier.announce(conn, view.incident_id,
                                           f"🔁 Sự cố #{view.incident_id} mở lại: {', '.join(signals)}",
                                           view.severity, deferred_sends=deferred_sends)
            except TelegramError as exc:
                self.metrics.inc_telegram_error(exc.reason)
                log_telegram_error(view.incident_id, exc)
                continue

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

    def _watermark(self, conn, views, now, deferred_sends: list | None = None) -> None:
        """Move the lock fields of open incidents; re-render the cards that changed."""
        try:
            if self._last_watchdog_at is not None and now - self._last_watchdog_at <= 300.0:
                store.set_meta(conn, "watchdog_prometheus_at", format_time(self._last_watchdog_at), format_time(now))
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
                                      resolved=view.status == "resolved", kind=view.kind,
                                      deferred_sends=deferred_sends)
        except Exception as exc:
            # Alerts are already out: a watermark failure is retried on the next tick.
            log.warning("watermark chưa cập nhật được: %s: %s", type(exc).__name__, exc)

