import json
import logging
import os
import pathlib
import sqlite3
import threading
import time
from dataclasses import dataclass, field

from core.clock import RealClock, format_time, parse_time
from core import evidence
from core.correlator import DOWN, UNKNOWN, UP, attribute
from core.dag import Dag, load_json as load_dag_json
from core.watermark import (
    DEFAULT_LAGS, MAX_TIMEOUT, PROMETHEUS, IncidentClock, Watermarks, descendants, source_of,
)
from delivery.metrics import METRICS
from delivery.notifier import (
    CHANNEL, LogOnlyTelegram, Notifier, NotifierStoreError, RateLimitedTelegram, TelegramClient,
    TelegramError, card_reply_markup, log_telegram_error, noc_stage_of, render_card,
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
#   3. Notifier     -> Telegram, sent at once, then edited in place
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
STATE_LABEL = "moni_state"   # down (default) | unknown | anomaly
# moni_state: anomaly marks a symptom that is not an outage (high CPU, memory,
# disk, z-score anomalies). It never becomes obs(v): it does not
# propagate through the DAG and has no blast radius. It joins an open incident
# whose branch covers its node, or else gets an anomaly card of its own.
ANOMALY = "anomaly"
ANOMALY_PREFIX = "anomaly:"
VALID_STATES = frozenset({"down", "unknown", ANOMALY})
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
# L34 · E3 precursor: an anomaly on the root node or one of its operational ancestors
# that started at least PRECURSOR_MIN_LEAD before the outage's t0 (and no more than
# PRECURSOR_WINDOW before it), still firing at t0 or cleared at most PRECURSOR_MAX_GAP
# before it, is shown on the outage card as an earlier sign. It is a time-and-DAG
# heuristic: the card never calls it the cause. An anomaly that starts after the
# outage (e.g. packet loss whose for: 2m makes it fire later) is never a precursor.
PRECURSOR_WINDOW = 1800.0
PRECURSOR_MIN_LEAD = 15.0
PRECURSOR_MAX_GAP = 300.0
# Recovery stagger: when a root recovers, its former symptoms may still fire
# until Prometheus' next scrape/evaluation. They get this long before they may
# open an incident of their own (no 4-second ghost cards).
RECOVERY_GRACE = 30.0

# ENG-07: once the root of a locked DOWN incident is healthy again, the incident
# stays open ("recovering") while its consequences fade, at most this long
# (MONI_RECOVERY_HOLD). Basis: Đ, set provisionally until the benchmark has
# measured how long the tail lasts.
RECOVERY_HOLD = 900.0
# L60 (baseline 17/12): the same anomaly signal back on the same node within this many
# seconds after its card closed reopens that card (an edit, no ring) instead of a new one.
ANOMALY_REOPEN_WINDOW = 1800.0
# ENG-01: maximum time gap (seconds) within which a child anomaly starting after
# an ancestor's open anomaly on the DAG is folded as a symptom into the ancestor's card.
ANOMALY_CHAIN_WINDOW = 180.0
# ENG-01: tolerated skew (seconds) for a child anomaly that crosses its threshold
# slightly *before* its ancestor (same `for:`, ~2 evaluation intervals of 15 s).
# Within -ANOMALY_CHAIN_SKEW <= dt <= 0 the child is still folded; if the child
# already opened its own (not yet root-locked) card, that card is relocated to
# the ancestor's root in place, so the result stays one card.
ANOMALY_CHAIN_SKEW = 30.0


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
    root_locked: bool = False
    impact_locked: bool = False
    stabilized_by_timeout: bool = False
    dag_version: str = ""
    simulated: tuple = ()   # CLN-06: simulated DAG nodes, shown as "(mô phỏng)" on the card
    recovering_since: str | None = None   # ENG-07
    consequences: list = field(default_factory=list)   # ENG-07: still firing while recovering
    residual: list = field(default_factory=list)       # ENG-07: still firing when the hold ran out
    closed_at: str | None = None
    close_note: str | None = None
    evidence_note: str = ""   # L32 · E1: what the raw-metric snapshot showed
    precursors: list = field(default_factory=list)   # L34 · E3: "alert@node HH:MM:SS"
    flaps: int = 0   # L60: times this anomaly card was reopened by the same signal
    acked_at: str | None = None
    acked_by: str | None = None
    op_closed_at: str | None = None
    op_closed_by: str | None = None
    op_note: str | None = None
    show_noc_warning: bool = False

    @property
    def kind(self) -> str:
        return ANOMALY if self.root_cause.startswith(ANOMALY_PREFIX) else "incident"

    def card(self) -> dict:
        return {
            "kind": self.kind,
            "incident_id": self.incident_id, "root_cause": self.root_cause,
            "status": self.status, "severity": self.severity,
            "blast_radius": self.blast_radius, "alerts": self.alerts,
            "root_locked": self.root_locked, "impact_locked": self.impact_locked,
            "stabilized_by_timeout": self.stabilized_by_timeout,
            "t0": self.t0, "dag_version": self.dag_version,
            "simulated": list(self.simulated),
            "recovering_since": self.recovering_since,
            "consequences": list(self.consequences),
            "residual": list(self.residual),
            "closed_at": self.closed_at,
            "close_note": self.close_note,
            "evidence_note": self.evidence_note,
            "precursors": list(self.precursors),
            "flapping": self.flaps > 0,
            "flaps": self.flaps,
            "acked_at": self.acked_at,
            "acked_by": self.acked_by,
            "op_closed_at": self.op_closed_at,
            "op_closed_by": self.op_closed_by,
            "op_note": self.op_note,
            "show_noc_warning": self.show_noc_warning,
        }

    def reply_markup(self) -> dict | None:
        if self.superseded_by is not None or self.merged_into is not None:
            return {"inline_keyboard": []}
        return card_reply_markup(self.card())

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




class Engine:
    def __init__(self, db_target, clock=None, dag=None, notifier=None,
                 watermarks=None,
                 metrics=None, recovery_grace=RECOVERY_GRACE,
                 anomaly_chain_window=ANOMALY_CHAIN_WINDOW,
                 anomaly_chain_skew=ANOMALY_CHAIN_SKEW,
                 recovery_hold=RECOVERY_HOLD,
                 dag_path: str | None = None):
        self.db_target = db_target
        self.clock = clock or RealClock()
        self.dag = dag or _empty_dag()
        self.dag_path = dag_path or ""
        self._dag_mtime_ns: int | None = None
        if self.dag_path and pathlib.Path(self.dag_path).exists():
            try:
                self._dag_mtime_ns = pathlib.Path(self.dag_path).stat().st_mtime_ns
            except OSError:
                self._dag_mtime_ns = None
        telegram = RateLimitedTelegram(LogOnlyTelegram(), self.clock)
        self.notifier = notifier or Notifier(telegram, "local", self.clock)
        lags = dict(DEFAULT_LAGS)
        for node in self.dag.nodes.values():
            lags.setdefault(source_of(node), DEFAULT_LAGS[PROMETHEUS])
        self.watermarks = watermarks or Watermarks(lags)
        self.metrics = metrics or METRICS
        self.recovery_grace = float(recovery_grace)
        self.anomaly_chain_window = float(anomaly_chain_window)
        self.anomaly_chain_skew = float(anomaly_chain_skew)
        self.recovery_hold = float(recovery_hold)
        self._residual_seen: set[int] = set()   # residual episodes already counted
        self.reconciler = None
        # L32 · E1: raw-metric evidence for blind alerts.
        self.evidence_probe = None        # object with take(now) -> evidence.Snapshot
        self._evidence_notes: dict[str, str] = {}
        self._seen_alive: set = set()
        self._seen_dead: set = set()
        self._judged_blind: set = set()

        self._lock = threading.RLock()
        self._unknown: set[str] = set()              # fingerprints forced to UNKNOWN
        self._unmapped_warned: set[str] = set()      # service labels already logged as not in the DAG
        self._clocks: dict[int, IncidentClock] = {}  # incident_id -> watermark clock
        self._grace: dict[int, float] = {}           # episode id -> no own incident before this time
        self._reopened: dict[int, list] = {}
        self._flaps: dict[int, int] = {}             # L60: anomaly incident id -> reopen count         # ENG-10: incident id -> "alertname@node" that reopened it
        self._dag_saved = False
        self._hydrated = False
        self._last_watchdog_at: float | None = None
        self._obs: dict = {}     # last round's obs(v), for tests and debugging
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
        try:
            recovery_hold = float(os.environ.get("MONI_RECOVERY_HOLD", "") or RECOVERY_HOLD)
        except ValueError:
            log.warning("MONI_RECOVERY_HOLD không phải số, dùng mặc định %.0fs", RECOVERY_HOLD)
            recovery_hold = RECOVERY_HOLD
        engine = cls(db_target, clock=clock, dag=dag, notifier=notifier,
                     metrics=metrics, recovery_hold=recovery_hold, dag_path=dag_path)
        if prometheus:
            from storage.prom_evidence import PromEvidence
            engine.evidence_probe = PromEvidence(prometheus)
        engine.reconciler = Reconciler(engine, normalize_alert,
                                       alertmanager_url=os.environ.get("ALERTMANAGER_URL", ""),
                                       prometheus_url=prometheus)
        return engine

    def reload_dag_if_changed(self) -> bool:
        """SCALE-01: zero-downtime atomic hot-reload when ``WEBHOOK_DAG`` (``.runtime/dag.json``) updates."""
        if not self.dag_path:
            return False
        path = pathlib.Path(self.dag_path)
        try:
            st = path.stat()
        except OSError:
            return False
        if self._dag_mtime_ns is not None and st.st_mtime_ns == self._dag_mtime_ns:
            return False
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
            new_dag = load_dag_json(raw)
        except Exception as exc:
            log.warning("không nạp được WEBHOOK_DAG=%s khi hot-reload: %s", self.dag_path, exc)
            return False
        with self._lock:
            self._dag_mtime_ns = st.st_mtime_ns
            if new_dag.version == self.dag.version:
                return False
            old_ver = self.dag.version
            self.dag = new_dag
            self._dag_saved = False
            self._unmapped_warned.clear()
            from core.watermark import SourceState
            for node in self.dag.nodes.values():
                self.watermarks.sources.setdefault(source_of(node), SourceState(lag=DEFAULT_LAGS[PROMETHEUS]))
            log.info(
                "hot-reload DAG thành công không cần restart: %s -> %s (%d node) từ %s",
                old_ver, new_dag.version, len(new_dag.nodes), self.dag_path,
            )
            return True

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
            elif alert["alertname"] in BYPASS_ALERTS and not (
                group_key == "reconcile-close" and alert["status"] == "resolved"
            ):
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
            self.reload_dag_if_changed()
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
                    stage = "notifier"
                    self._notify(conn, views, deferred_sends)                          # 3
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
            self.reload_dag_if_changed()
            now = self.clock.now()
            try:
                conn = self.connect()
                try:
                    self._ensure_hydrated(conn)
                    views, created = self._correlate(conn, now)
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
        """One timer round: due edits, stale-reconcile check, refresh, due edits again."""
        self._try_hydrate()
        self.notifier.flush(self.connect)
        if self.reconciler is not None:
            self.reconciler.check_stale()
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
                        if self.reconciler is not None:
                            self.reconciler.check_stale()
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

    def _precursors(self, conn, root: str, t0_text) -> list:
        """L34 · E3: anomalies on ``root`` or its ancestors that began before the outage."""
        if not t0_text or root not in self.dag.nodes:
            return []
        t0 = parse_time(t0_text)
        branch = {root} | set(self.dag.ancestors(root))
        found = []
        for ep in store.episodes_started_between(conn, format_time(t0 - PRECURSOR_WINDOW),
                                                 format_time(t0 - PRECURSOR_MIN_LEAD)):
            if not self._is_anomaly(ep) or self.node_of(ep["labels"]) not in branch:
                continue
            if ep["ends_at"] and ep["status"] == "resolved" and parse_time(ep["ends_at"]) < t0 - PRECURSOR_MAX_GAP:
                continue
            name = f"{ep['alertname']}@{self.node_of(ep['labels'])}"
            if all(not p.startswith(name + " ") for p in found):
                found.append(f"{name} {ep['starts_at']}")
        return found

    def _observe(self, episodes: list, *, channel_down: bool = False, every_path: bool = False):
        states = []
        for ep in episodes:
            if ep.get("forced_unknown") or ep["fingerprint"] in self._unknown:
                states.append(UNKNOWN)
                continue
            if channel_down:
                path = str(ep["labels"].get("path") or "").strip().lower()
                if every_path or path not in OUT_OF_BAND_PATHS:
                    states.append(UNKNOWN)
                    continue
            raw = str(ep["labels"].get(STATE_LABEL, "down")).lower()
            states.append(UNKNOWN if raw == "unknown" else DOWN)
        return DOWN if DOWN in states else UNKNOWN

    def _evidence_snapshot(self, conn, now: float, fresh: bool = False):
        """Latest stored snapshot; take a new one when it is older than 20 s (L32), or
        when a blind signal arrived that no snapshot has judged yet (L52: VM2 cut off 30 s
        after ping was blocked, a 15 s old snapshot still showed it alive)."""
        latest = store.latest_evidence_snapshot(conn, now)
        if self.evidence_probe is not None and (latest is None or fresh or now - latest.taken_at > 20.0):
            try:
                snap = self.evidence_probe.take(now)
            except Exception as exc:  # Prometheus down or slow: decide as before L32
                log.warning("không lấy được ảnh bằng chứng từ Prometheus: %s", type(exc).__name__)
                return latest
            store.insert_evidence_snapshot(conn, snap)
            return snap
        return latest

    def _apply_evidence(self, conn, now: float, obs: dict, by_node: dict, anomalies: dict) -> None:
        """L32 · E1: re-judge nodes whose firing alerts are all blind (evidence.BLIND_ALERTS)."""
        self._evidence_notes = {}
        self._seen_alive = set()   # L39: nodes E1 found alive this round (lost observation)
        self._seen_dead = set()    # L47: nodes E1 found dead on every path this round
        blind = sorted(n for n, eps in by_node.items()
                       if eps and all(evidence.is_blind(ep["labels"]) for ep in eps))
        if not blind:
            return
        blind_ids = {ep["id"] for n in blind for ep in by_node[n]}
        snap = self._evidence_snapshot(conn, now, fresh=bool(blind_ids - self._judged_blind))
        self._judged_blind = blind_ids
        if not evidence.fresh(snap, now):
            return
        for node in blind:
            verdict = evidence.decide(self.dag, self.node_of, node, snap)
            if verdict.kind == evidence.UNDECIDED:
                # L47: a node with no series of its own (ExporterDown labels node-exporter,
                # but up{job="node"} carries only the host) cannot be decided by itself; when
                # an ancestor is dead on every path, it is that ancestor's outage.
                for anc in self.dag.order:
                    if anc in self.dag.ancestors(node):
                        up_there = evidence.decide(self.dag, self.node_of, anc, snap)
                        if up_there.kind == evidence.ALL_DEAD:
                            verdict = up_there
                            break
            if verdict.kind == evidence.CHANNEL_DOWN:
                if obs.get(verdict.observer) in (None, UP):
                    obs[verdict.observer] = DOWN
                self._evidence_notes.setdefault(verdict.observer, verdict.note)
            elif verdict.kind == evidence.ALIVE:
                # Not down: a lost observation, shown as an anomaly card of its own. It
                # must not hide a child that is really down (W2 in the protocol).
                # L32b: blind alerts that already belong to an open incident (e.g. EC2
                # behind a tunnel that just came back) are its recovery tail: leave them.
                # L38: the node's own lost-observation card is not a recovery tail.
                own_card = {
                    inc["id"] for inc in store.open_incidents(conn)
                    if inc["root_cause"] == ANOMALY_PREFIX + node}
                if any(set(store.open_incidents_of_episode(conn, ep["id"])) - own_card
                       for ep in by_node[node]):
                    continue
                # L61 (baseline 17/12 02:22, #358): the same tail after that incident has
                # already closed (a short tunnel blip closes it before keep_firing_for
                # lets EC2's alerts go). Within the recovery hold it ends by itself; a
                # blind signal still there after the hold gets its card then.
                if all(self._tail_of_closed(conn, ep, now) for ep in by_node[node]):
                    by_node.pop(node)
                    obs.pop(node, None)
                    self._seen_alive.add(node)
                    continue
                anomalies.setdefault(node, []).extend(by_node.pop(node))
                obs.pop(node, None)
                self._seen_alive.add(node)
                self._evidence_notes.setdefault(ANOMALY_PREFIX + node, verdict.note)
            elif verdict.kind == evidence.ALL_DEAD:
                # Lift to the highest ancestor that is dead on every path too (VM2 cut off:
                # cAdvisor's ExporterDown arrives before the host's HostDown).
                target = node
                for anc in self.dag.order:
                    if anc in self.dag.ancestors(node) and obs.get(anc) in (None, UP) and \
                            evidence.decide(self.dag, self.node_of, anc, snap).kind == evidence.ALL_DEAD:
                        target = anc
                        break
                obs[target] = DOWN
                self._seen_dead.add(target)
                if target != node:
                    obs[node] = DOWN
                self._evidence_notes.setdefault(target, verdict.note if target == node else
                                                evidence.decide(self.dag, self.node_of, target, snap).note)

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
        self._apply_evidence(conn, now, obs, by_node, anomalies)
        # CLN-03: while an observation channel (e.g. vpn-tunnel) is DOWN, only
        # episodes traversing that channel (or lacking a path label) become
        # UNKNOWN; independent out-of-band paths (public, public_api) keep their state.
        # L62: channels chain (EC2 -> vpn-tunnel -> vm1-uplink). Walk them parents first; a
        # channel blinded by a dead channel above blinds what it watches too, and a dead
        # uplink blinds out-of-band (public) paths as well.
        rank = {n: i for i, n in enumerate(self.dag.order)}
        blind_from: dict[str, str] = {}   # blinded node -> the dead channel at the top
        for src, child in sorted(self.dag.observations, key=lambda p: (rank.get(p[0], 0), p[1])):
            top = src if obs.get(src) == DOWN else blind_from.get(src)
            if top is None:
                continue
            blind_from.setdefault(child, top)
            if child in by_node:
                obs[child] = self._observe(by_node[child], channel_down=True,
                                           every_path=evidence.is_uplink(self.dag, top))
        self._blind_from = blind_from
        self._obs = obs
        open_incs = {inc["id"]: inc for inc in store.open_incidents(conn)}
        attribution = attribute(self.dag, obs)
        raw_roots = list(attribution.roots)
        raw_root_set = set(raw_roots)
        observer_folded_into: dict[str, str] = {}
        for r in raw_roots:
            if r in blind_from and blind_from[r] in raw_root_set:
                continue  # L62: blinded from above; it belongs to that channel's incident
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
        for child, top in blind_from.items():  # L62: blinded through a chain of channels
            if child in raw_root_set and obs.get(child) == UNKNOWN and top in raw_root_set:
                blinded_into.setdefault(child, top)
        roots = [r for r in raw_roots if r not in observer_folded_into and r not in blinded_into]
        root_set = set(roots)
        # L44: a node blinded only because its observation channel is dead explains nothing.
        # A descendant still seen DOWN over an independent path (Caddy over the public
        # /healthz while the tunnel to EC2 is cut) is a root of its own, unless a confirmed
        # DOWN ancestor explains it. A node UNKNOWN by its own signal (switch unreachable)
        # is not blinded and keeps absorbing its children, as before.
        for src, child in self.dag.observations:
            if obs.get(src) != DOWN or obs.get(child) == DOWN:
                continue
            for node in sorted(descendants(self.dag, child)):
                if (node not in root_set and obs.get(node) == DOWN
                        and not any(obs.get(a) == DOWN for a in self.dag.ancestors(node))):
                    roots.append(node)
                    root_set.add(node)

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
            if node in self._seen_alive:
                return False  # L39: E1 sees the node alive: not the old outage flapping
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
                    live_scope |= self._anomaly_scope(root, {n for n, _ in attribution.impact.get(root, set())})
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
                    # another node (a consequence tail) only edits the card.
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
                affected = {n for n, _ in attribution.impact.get(root, set())}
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

        def build(inc_id, root, node, eps_root, symptoms, radius, t0):
            inc = store.get_incident(conn, inc_id)
            linked = list(eps_root) + list(symptoms)
            # L17: a node we cannot see (UNKNOWN, e.g. EC2 behind a cut tunnel) does not
            # set the card's severity; only when every signal is UNKNOWN do they count.
            unknown_nodes = set((radius or {}).get("unknown", []))
            counted = [ep for ep in linked if self.node_of(ep["labels"]) not in unknown_nodes]
            if not counted and not eps_root and root in self._evidence_notes:
                # L32b: a channel found dead from raw metrics, before its own alert arrives:
                # what we cannot see (UNKNOWN) does not set the card's severity either.
                severity = "warning"
            else:
                severity = _max_severity([ep.get("severity") for ep in counted or linked])
            if root in self._seen_dead:
                # L47: dead on every path is an outage, even when the first signal to
                # arrive is a warning-level ExporterDown: no second ring when HostDown lands.
                severity = "critical"
            if root.startswith(ANOMALY_PREFIX) and root[len(ANOMALY_PREFIX):] in self._seen_alive:
                # L61: raw metrics show the node alive, so its HostDown is a lost
                # observation, not an outage: the card is never CRITICAL (#358 rang as one).
                severity = "warning"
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
                alerts=sorted({_alert_name(ep) for ep in linked}),
                keys=[episode_key(ep["fingerprint"], ep["starts_at"]) for ep in linked],
                episode_ids=[ep["id"] for ep in linked],
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                acked_at=inc.get("acked_at"),
                acked_by=inc.get("acked_by"),
                op_closed_at=inc.get("op_closed_at"),
                op_closed_by=inc.get("op_closed_by"),
                op_note=inc.get("op_note"),
            )
            view.evidence_note = self._evidence_notes.get(root, "")
            if root == node:
                view.precursors = self._precursors(conn, root, inc["t0"])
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
            # L62: everything blinded through a chain of channels from this root.
            blinded |= {n for n, top in blind_from.items() if top == root and obs.get(n) == UNKNOWN}
            if blinded:
                radius["unknown"] = sorted(set(radius.get("unknown", [])) | blinded)
            affected = {n for n, _ in attribution.impact.get(root, set())}
            watched = {child for src, child in self.dag.observations if src == root}
            watched |= {n for n, top in blind_from.items() if top == root}  # L62
            watched_symptoms = watched - root_set
            folded_observers = {obs_node for obs_node, target in observer_folded_into.items() if target == root}
            eps_root = by_node.get(root, [])
            symptoms = [ep for n in sorted(affected | watched_symptoms | folded_observers)
                        for ep in by_node.get(n, [])]
            symptoms += [ep for n in sorted(home_eps) if anomaly_home[n] == root
                         for ep in home_eps[n]]
            # L32: a channel found dead from raw metrics has no alert of its own yet.
            t0 = format_time(min((parse_time(ep["starts_at"]) for ep in eps_root or symptoms),
                                 default=now))
            relocated_from = None
            inc = by_root.get(root)
            if inc is None:
                below = affected | descendants(self.dag, root) | watched | folded_observers
                for cand in sorted(open_incs.values(), key=lambda i: i["id"]):
                    # L35 · E4: a lost-observation/anomaly card on the root node itself turns
                    # into the outage card when the node really dies (same thread, no false
                    # RESOLVED on the anomaly card).
                    # Only a lost-observation card (every signal a blind one, E1): a real
                    # anomaly on that node keeps its own card (E3 shows it as a precursor).
                    own_anomaly = (cand["root_cause"] == ANOMALY_PREFIX + root
                                   and all(ep["alertname"] in evidence.BLIND_ALERTS
                                           for ep in store.linked_episodes(conn, cand["id"])))
                    # L52: the lock fixes WHICH node is the root; the own lost-observation
                    # card keeps the same node (VM2) and only turns into its outage, so it
                    # moves even when locked (the lab cut came 30-90 s after the lock).
                    if (cand["id"] in claimed or cand["root_cause"] in root_set
                            or (cand["root_cause"] not in below and not own_anomaly)
                            or (cand["root_locked_at"] is not None and not own_anomaly)):
                        continue
                    if store.relocate_root(conn, cand["id"], root, t0, stamp,
                                           allow_locked=own_anomaly):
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
            view = build(inc_id, root, root, eps_root, symptoms, radius, t0)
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
                inc = self._flapping_anomaly(conn, root, eps, now, stamp, claimed)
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
                        precursors=self._precursors(conn, root, inc["t0"]),
                        acked_at=inc.get("acked_at"),
                        acked_by=inc.get("acked_by"),
                        op_closed_at=inc.get("op_closed_at"),
                        op_closed_by=inc.get("op_closed_by"),
                        op_note=inc.get("op_note"),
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
            linked = store.linked_episodes(conn, inc["id"])
            close_note = next(
                (ep.get("annotations", {}).get("close_note")
                 for ep in linked if (ep.get("annotations") or {}).get("close_note")),
                None,
            )
            view = IncidentView(
                incident_id=inc["id"], root_cause=root,
                root_node=root if root in self.dag.nodes else None, t0=inc["t0"],
                status="resolved", severity=inc["severity"] or "warning",
                blast_radius=inc["blast_radius"] or {},
                alerts=sorted({_alert_name(ep) for ep in linked}),
                root_locked=inc["root_locked_at"] is not None,
                impact_locked=inc["impact_locked_at"] is not None,
                stabilized_by_timeout=inc["stabilized_by_timeout"],
                dag_version=inc["dag_version"],
                merged_into=owner if still_abnormal else None,
                superseded_by=successor.incident_id if successor else None,
                superseded_root=successor.root_cause if successor else "",
                recovering_since=since, residual=residual_names, closed_at=stamp,
                close_note=close_note,
                precursors=[] if still_abnormal else self._precursors(conn, root, inc["t0"]),
                acked_at=inc.get("acked_at"),
                acked_by=inc.get("acked_by"),
                op_closed_at=inc.get("op_closed_at"),
                op_closed_by=inc.get("op_closed_by"),
                op_note=inc.get("op_note"),
                show_noc_warning=bool(getattr(self.notifier.telegram, "supports_markup", False)
                                      and getattr(self.notifier.telegram, "real", False)),
            )
            views[inc["id"]] = view
        simulated = tuple(sorted(nid for nid, node in self.dag.nodes.items() if node.simulated))
        for view in views.values():
            view.simulated = simulated
        self.metrics.set_recovering(sum(1 for v in views.values()
                                        if v.status == "open" and v.recovering_since))
        unacked_cnt, awaiting_cnt = store.noc_backlog_counts(conn)
        self.metrics.set_noc_backlog(unacked_cnt, awaiting_cnt)
        return list(views.values()), created

    # -- 3. Notifier ----------------------------------------------------------------------------

    def _tail_of_closed(self, conn, ep, now) -> bool:
        """L61: ``ep`` belonged to an incident other than its node's own lost-observation
        card that closed less than RECOVERY_HOLD ago."""
        for inc_id in store.incidents_of_episode(conn, ep["id"]):
            inc = store.get_incident(conn, inc_id)
            if (inc and inc["status"] == "resolved" and inc["resolved_at"]
                    and not inc["root_cause"].startswith(ANOMALY_PREFIX)
                    and now - parse_time(inc["resolved_at"]) < self.recovery_hold):
                return True
        return False

    def _flapping_anomaly(self, conn, root, eps, now, stamp, claimed) -> dict | None:
        """L60: the anomaly card on ``root`` that closed within ANOMALY_REOPEN_WINDOW and
        already holds one of these signals, reopened; None when there is none.

        Telegram does not ring on an edit, so a path that comes and goes for an hour is
        one card that says how often it came back, not one ring per return. A new signal
        on the node, or a return after the window, still opens a new card; a rise to
        CRITICAL still rings (Notifier)."""
        cand = store.recently_resolved_incident(conn, root, format_time(now - ANOMALY_REOPEN_WINDOW))
        if cand is None or cand["id"] in claimed or cand["dag_version"] != self.dag.version:
            return None
        held = {e["alertname"] for e in store.linked_episodes(conn, cand["id"])}
        if not held & {ep["alertname"] for ep in eps}:
            return None
        store.reopen_incident(conn, cand["id"], stamp)
        self._flaps[cand["id"]] = self._flaps.get(cand["id"], 0) + 1
        log.info("bất thường #%s: %s quay lại sau khi đóng, mở lại thẻ cũ (lần %s), không reo",
                 cand["id"], root, self._flaps[cand["id"]])
        return store.get_incident(conn, cand["id"])

    def _notify(self, conn, views, deferred_sends: list | None = None) -> None:
        """Step 5. A Telegram error skips that card; a later round retries it."""
        for view in sorted(views, key=lambda v: v.incident_id):
            view.flaps = self._flaps.get(view.incident_id, 0)
            try:
                if view.status == "resolved" and self.notifier.card(conn, view.incident_id) is None:
                    continue  # never carded (opened and closed between two rounds): nothing to edit
                turns_outage = bool(view.relocated_from and view.relocated_from.startswith(ANOMALY_PREFIX)
                                    and view.kind != "anomaly" and view.status != "resolved")
                self.notifier.publish(conn, view.incident_id, view.text(), view.severity,
                                      resolved=view.status == "resolved", kind=view.kind,
                                      deferred_sends=deferred_sends,
                                      root=view.root_cause, root_locked=bool(view.root_locked),
                                      ring_on_critical=not turns_outage,
                                      reply_markup=view.reply_markup())
                if turns_outage:
                    # L35 · E4: Telegram does not ring on an edit; an anomaly card that turns
                    # into an outage card is a new alert.
                    self.notifier.announce(conn, view.incident_id,
                                           f"‼️ Bất thường #{view.incident_id} thành sự cố "
                                           f"[{view.severity.upper()}]: gốc {view.root_cause}",
                                           view.severity, deferred_sends=deferred_sends,
                                           root=view.root_cause, root_locked=bool(view.root_locked))
                signals = self._reopened.pop(view.incident_id, None)
                if signals:
                    # ENG-10: Telegram does not ring on an edit; a reopen is a new alert.
                    self.notifier.announce(conn, view.incident_id,
                                           f"🔁 Sự cố #{view.incident_id} mở lại: {', '.join(signals)}",
                                           view.severity, deferred_sends=deferred_sends,
                                           root=view.root_cause, root_locked=bool(view.root_locked))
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
                                      deferred_sends=deferred_sends,
                                      root=view.root_cause, root_locked=bool(view.root_locked),
                                      reply_markup=view.reply_markup())
        except Exception as exc:
            # Alerts are already out: a watermark failure is retried on the next tick.
            log.warning("watermark chưa cập nhật được: %s: %s", type(exc).__name__, exc)

    # -- NOC-01: Operational ACK & CLOSE Lifecycle + Telegram Bot Poller -------------------

    def _build_view_from_db(self, conn, inc: dict) -> IncidentView:
        root = inc["root_cause"]
        linked = store.linked_episodes(conn, inc["id"])
        firing_by_id = {ep["id"]: ep for ep in store.firing_episodes(conn)}
        live_eps = [firing_by_id[eid] for eid, _ in store.episodes_of_incident(conn, inc["id"])
                    if eid in firing_by_id]
        consequences = sorted({_alert_name(ep) for ep in live_eps}) if inc.get("recovering_since") else []
        close_note = next(
            (ep.get("annotations", {}).get("close_note")
             for ep in linked if (ep.get("annotations") or {}).get("close_note")),
            None,
        )
        simulated = tuple(sorted(nid for nid, node in self.dag.nodes.items() if node.simulated))
        return IncidentView(
            incident_id=inc["id"],
            root_cause=root,
            root_node=root if root in self.dag.nodes else None,
            t0=inc["t0"],
            status=inc["status"],
            severity=inc.get("severity") or "warning",
            blast_radius=inc.get("blast_radius") or {},
            alerts=sorted({_alert_name(ep) for ep in linked}),
            root_locked=inc.get("root_locked_at") is not None,
            impact_locked=inc.get("impact_locked_at") is not None,
            stabilized_by_timeout=bool(inc.get("stabilized_by_timeout")),
            dag_version=inc.get("dag_version") or self.dag.version,
            simulated=simulated,
            recovering_since=inc.get("recovering_since"),
            consequences=consequences,
            closed_at=inc.get("resolved_at"),
            close_note=close_note,
            evidence_note=self._evidence_notes.get(root, ""),
            precursors=self._precursors(conn, root, inc["t0"]),
            flaps=self._flaps.get(inc["id"], 0),
            acked_at=inc.get("acked_at"),
            acked_by=inc.get("acked_by"),
            op_closed_at=inc.get("op_closed_at"),
            op_closed_by=inc.get("op_closed_by"),
            op_note=inc.get("op_note"),
            show_noc_warning=True,
        )

    def apply_operator_action(
        self,
        incident_id: int,
        action: str,
        actor: str,
        note: str = "",
    ) -> tuple[bool, int, str, dict | None]:
        """Execute NOC operator ``ack`` or ``close`` transition on ``incident_id``.

        Returns ``(ok, http_status, message, updated_incident_dict)``.
        State guard: ``close`` is rejected (409) while ``status == 'open'`` and
        ``recovering_since`` is empty — an active unrecovered outage can be ACKed,
        never operationally closed until telemetry recovers.
        """
        act = (action or "").strip().lower()
        who = (actor or "").strip() or "noc-operator"
        clean_note = (note or "").strip()
        if act not in ("ack", "close"):
            return False, 400, f"Hành động không hợp lệ: {action!r} (chỉ hỗ trợ 'ack' hoặc 'close')", None

        with self._lock:
            now_iso = self._now_text()
            conn = self.connect()
            try:
                self._ensure_hydrated(conn)
                inc = store.get_incident(conn, int(incident_id))
                if inc is None:
                    return False, 404, f"Không tìm thấy sự cố #{incident_id}", None

                if act == "close" and inc["status"] == "open" and not inc.get("recovering_since"):
                    return (
                        False,
                        409,
                        f"Sự cố #{incident_id} vẫn đang lỗi (chưa hồi phục tín hiệu); "
                        "chỉ được Nhận xử lý (ACK), chưa thể Đóng ca (CLOSE)",
                        inc,
                    )

                if act == "ack":
                    updated = store.ack_incident(conn, int(incident_id), who, at_iso=now_iso, note=clean_note)
                    msg = f"Đã ghi nhận {who} nhận xử lý (ACK) sự cố #{incident_id}"
                else:
                    updated = store.close_incident_ticket(conn, int(incident_id), who, at_iso=now_iso, note=clean_note)
                    msg = f"Đã đóng ca (CLOSE) sự cố #{incident_id} bởi {who}"

                unacked_cnt, awaiting_cnt = store.noc_backlog_counts(conn)
                self.metrics.set_noc_backlog(unacked_cnt, awaiting_cnt)

                if updated is not None and self.notifier.card(conn, int(incident_id)) is not None:
                    view = self._build_view_from_db(conn, updated)
                    try:
                        self.notifier.publish(
                            conn,
                            view.incident_id,
                            view.text(),
                            view.severity,
                            resolved=view.status == "resolved",
                            kind=view.kind,
                            root=view.root_cause,
                            root_locked=bool(view.root_locked),
                            ring_on_critical=False,
                            reply_markup=view.reply_markup(),
                        )
                    except TelegramError as exc:
                        self.metrics.inc_telegram_error(exc.reason)
                        log_telegram_error(view.incident_id, exc)
            finally:
                conn.close()

        self.notifier.flush(self.connect, force=True)
        stage = noc_stage_of(updated) if updated else ""
        if updated is not None:
            updated = dict(updated, noc_stage=stage)
        return True, 200, msg, updated

    @staticmethod
    def _telegram_actor(user: dict | None) -> str:
        if not user:
            return "telegram"
        uname = str(user.get("username") or "").strip()
        if uname:
            return f"@{uname}"
        full = " ".join(
            p for p in (str(user.get("first_name") or "").strip(), str(user.get("last_name") or "").strip()) if p
        )
        return full or f"tg:{user.get('id', '?')}"

    def handle_telegram_update(self, update: dict) -> bool:
        """Process one Telegram ``callback_query`` or ``/ack`` / ``/close`` command securely.

        Security boundary: ignores any update whose ``chat.id`` does not match ``notifier.chat_id``.
        """
        expected_chat = str(self.notifier.chat_id or "").strip()
        if not expected_chat or expected_chat == "local":
            return False

        cb = update.get("callback_query")
        if isinstance(cb, dict):
            msg = cb.get("message") or {}
            chat_id = str((msg.get("chat") or {}).get("id", ""))
            cb_id = str(cb.get("id") or "")
            if chat_id != expected_chat:
                log.warning("bỏ qua callback_query từ chat lạ chat_id=%s", chat_id)
                return False
            data = str(cb.get("data") or "")
            act, sep, raw_id = data.partition(":")
            if not sep or act not in ("ack", "close") or not raw_id.isdigit():
                return False
            actor = self._telegram_actor(cb.get("from"))
            ok, _, reply_msg, _ = self.apply_operator_action(int(raw_id), act, actor)
            try:
                self.notifier.telegram.answer_callback(cb_id, text=reply_msg, show_alert=not ok)
            except TelegramError:
                pass
            return ok

        msg = update.get("message")
        if isinstance(msg, dict):
            chat_id = str((msg.get("chat") or {}).get("id", ""))
            if chat_id != expected_chat:
                return False
            text = str(msg.get("text") or "").strip()
            if not text.startswith("/"):
                return False
            parts = text.split(None, 2)
            cmd = parts[0].split("@", 1)[0].lower()
            if cmd not in ("/ack", "/close") or len(parts) < 2:
                return False
            raw_id = parts[1].lstrip("#")
            if not raw_id.isdigit():
                return False
            note = parts[2] if len(parts) >= 3 else ""
            actor = self._telegram_actor(msg.get("from"))
            ok, _, reply_msg, _ = self.apply_operator_action(int(raw_id), cmd[1:], actor, note=note)
            msg_id = msg.get("message_id")
            try:
                self.notifier.telegram.send(
                    self.notifier.chat_id,
                    f"{'✅' if ok else '⚠️'} {reply_msg}",
                    reply_to=str(msg_id) if msg_id else None,
                )
            except TelegramError:
                pass
            return ok
        return False

    def poll_telegram_once(self, timeout: int = 2) -> int:
        """Fetch and apply pending Telegram Bot updates, persisting ``telegram_update_offset``."""
        if not getattr(self.notifier.telegram, "real", False):
            return 0
        offset: int | None = None
        try:
            conn = self.connect()
            try:
                raw_off = store.get_meta(conn, "telegram_update_offset")
                if raw_off and raw_off.isdigit():
                    offset = int(raw_off)
            finally:
                conn.close()
        except Exception:
            offset = None

        updates = self.notifier.telegram.get_updates(offset=offset, timeout=timeout)
        if not updates:
            return 0
        handled = 0
        next_offset = offset
        for upd in updates:
            upd_id = upd.get("update_id")
            if isinstance(upd_id, int):
                next_offset = max(next_offset or 0, upd_id + 1)
            try:
                if self.handle_telegram_update(upd):
                    handled += 1
            except Exception:
                log.exception("lỗi xử lý Telegram update %s", upd_id)

        if next_offset is not None:
            try:
                conn = self.connect()
                try:
                    store.set_meta(conn, "telegram_update_offset", str(next_offset), self._now_text())
                finally:
                    conn.close()
            except Exception as exc:
                log.warning("không lưu được telegram_update_offset: %s", exc)
        return handled

    def start_telegram_poller(self, poll_timeout: int = 5):
        """Run outbound Telegram Bot long-polling in a background daemon thread (NAT/Tailscale safe)."""
        stop = threading.Event()
        if not getattr(self.notifier.telegram, "real", False):
            return stop

        def loop():
            while not stop.is_set():
                try:
                    self.poll_telegram_once(timeout=poll_timeout)
                except Exception as exc:
                    log.debug("telegram poller tạm nghỉ sau lỗi: %s", exc)
                    stop.wait(5.0)

        threading.Thread(target=loop, name="telegram-noc-poller", daemon=True).start()
        return stop

