"""Correlation & Blast Radius Engine Orchestrator (spec v12, section 3).

Layered pipeline architecture:
  - ``core/``:     Pure domain models (``models.py``), DAG (``dag.py``), 3-tier counterfactual
                   attribution (``correlator.py``), raw-metric evidence rules (``evidence.py``),
                   event-time watermarks (``watermark.py``), and stateful correlation stage
                   (``correlation.py``).
  - ``storage/``:  PostgreSQL / SQLite persistence (``store.py``, ``noc_store.py``), Prometheus
                   evidence probe (``prom_evidence.py``), and startup reconciler (``reconciler.py``).
  - ``delivery/``: Telegram transport & rate limiting (``telegram.py``), SRE card formatting &
                   inline keyboards (``cards.py``), coalescing card publisher (``notifier.py``),
                   and NOC operational lifecycle controller (``noc.py``).

``Engine`` coordinates the 4-step pipeline (``1. _ingest -> 2. _correlate -> 3. _notify -> 4. _watermark``),
zero-downtime ``dag.json`` hot-reloading, and background ticker/poller threads.
"""

from __future__ import annotations

import json
import logging
import os
import pathlib
import sqlite3
import threading
import time

from core.clock import RealClock, format_time, parse_time
from core.correlation import CorrelationMixin
from core.dag import load_json as load_dag_json
from core.models import (
    ANOMALY,
    ANOMALY_CHAIN_SKEW,
    ANOMALY_CHAIN_WINDOW,
    ANOMALY_PREFIX,
    ANOMALY_REOPEN_WINDOW,
    BYPASS_ALERTS,
    NODE_LABELS,
    OUT_OF_BAND_PATHS,
    PRECURSOR_MAX_GAP,
    PRECURSOR_MIN_LEAD,
    PRECURSOR_WINDOW,
    RECOVERY_GRACE,
    RECOVERY_HOLD,
    SEVERITY_ORDER,
    STATE_LABEL,
    VALID_STATES,
    WATCHDOG,
    IncidentView,
    _alert_name,
    _empty_dag,
    _max_severity,
    episode_key,
)
from core.watermark import (
    DEFAULT_LAGS,
    MAX_TIMEOUT,
    PROMETHEUS,
    IncidentClock,
    SourceState,
    Watermarks,
    source_of,
)
from delivery.metrics import METRICS
from delivery.noc import NocController
from delivery.notifier import (
    CHANNEL,
    LogOnlyTelegram,
    Notifier,
    NotifierStoreError,
    RateLimitedTelegram,
    TelegramClient,
    TelegramError,
    log_telegram_error,
)
from delivery.payload import normalize_alert
from storage import store
from storage.reconciler import Reconciler

__all__ = [
    "ANOMALY",
    "ANOMALY_CHAIN_SKEW",
    "ANOMALY_CHAIN_WINDOW",
    "ANOMALY_PREFIX",
    "ANOMALY_REOPEN_WINDOW",
    "BYPASS_ALERTS",
    "Engine",
    "IncidentView",
    "NODE_LABELS",
    "OUT_OF_BAND_PATHS",
    "PRECURSOR_MAX_GAP",
    "PRECURSOR_MIN_LEAD",
    "PRECURSOR_WINDOW",
    "RECOVERY_GRACE",
    "RECOVERY_HOLD",
    "SEVERITY_ORDER",
    "STATE_LABEL",
    "VALID_STATES",
    "WATCHDOG",
    "_alert_name",
    "_empty_dag",
    "_max_severity",
    "episode_key",
    "is_db_error",
]

log = logging.getLogger("webhook")


def is_db_error(exc: BaseException) -> bool:
    """Errors of the database itself (counted in moni_webhook_db_errors_total)."""
    if isinstance(exc, (NotifierStoreError, store.StoreError, sqlite3.Error)):
        return True
    psycopg = getattr(store, "psycopg", None)
    return psycopg is not None and isinstance(exc, psycopg.Error)


class Engine(CorrelationMixin):
    """Central 4-stage incident correlation & delivery pipeline orchestrator."""

    def __init__(
        self,
        db_target,
        clock=None,
        dag=None,
        notifier=None,
        watermarks=None,
        metrics=None,
        recovery_grace=RECOVERY_GRACE,
        anomaly_chain_window=ANOMALY_CHAIN_WINDOW,
        anomaly_chain_skew=ANOMALY_CHAIN_SKEW,
        recovery_hold=RECOVERY_HOLD,
        dag_path: str | None = None,
    ):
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
        self._residual_seen: set[int] = set()
        self.reconciler = None
        self.evidence_probe = None
        self._evidence_notes: dict[str, str] = {}
        self._seen_alive: set = set()
        self._seen_dead: set = set()
        self._judged_blind: set = set()

        self._lock = threading.RLock()
        self._unknown: set[str] = set()
        self._unmapped_warned: set[str] = set()
        self._clocks: dict[int, IncidentClock] = {}
        self._grace: dict[int, float] = {}
        self._reopened: dict[int, list] = {}
        self._flaps: dict[int, int] = {}
        self._dag_saved = False
        self._hydrated = False
        self._last_watchdog_at: float | None = None
        self._obs: dict = {}
        self.noc = NocController(self)
        self._try_hydrate()

    # -- Configuration & Zero-Downtime DAG Hot-Reload -----------------------------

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
        engine = cls(
            db_target,
            clock=clock,
            dag=dag,
            notifier=notifier,
            metrics=metrics,
            recovery_hold=recovery_hold,
            dag_path=dag_path,
        )
        if prometheus:
            from storage.prom_evidence import PromEvidence
            engine.evidence_probe = PromEvidence(prometheus)
        engine.reconciler = Reconciler(
            engine,
            normalize_alert,
            alertmanager_url=os.environ.get("ALERTMANAGER_URL", ""),
            prometheus_url=prometheus,
        )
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

    def node_of(self, labels: dict) -> str | None:
        """Resolve an alert's label set to a DAG node (never falling back from unknown service to host)."""
        node = self.dag.resolve(labels.get("node"))
        if node is not None:
            return node
        service = labels.get("service")
        if isinstance(service, str) and service.strip():
            node = self.dag.resolve(service)
            if node is None and service not in self._unmapped_warned:
                self._unmapped_warned.add(service)
                log.warning(
                    "service=%r (alertname=%s, host=%s) không có trong DAG %s: không quy về host, "
                    "mở thẻ riêng 'không khớp topology'. Kiểm tra rule hoặc inventory.",
                    service, labels.get("alertname"), labels.get("host"), self.dag.version,
                )
            return node
        for name in NODE_LABELS:
            node = self.dag.resolve(labels.get(name))
            if node is not None:
                return node
        return None

    def _source(self, node: str | None) -> str:
        return source_of(self.dag.nodes[node]) if node else PROMETHEUS

    # -- State Hydration from PostgreSQL / SQLite ---------------------------------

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
        now = self.clock.now()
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

        cutoff_iso = format_time(now - self.recovery_grace)
        for ep_id, resolved_at in store.active_symptom_graces(conn, cutoff_iso):
            try:
                until = parse_time(resolved_at) + self.recovery_grace
            except (TypeError, ValueError):
                continue
            if until > now:
                self._grace.setdefault(ep_id, until)

        self._unknown.update(store.forced_unknown_fingerprints(conn))
        self.notifier.restore(store.all_notifications_state(conn, CHANNEL))
        self._hydrated = True

    # -- Pipeline Entry Points (process, refresh, tick) ---------------------------

    def process(self, group_key, alerts):
        """Run one Alertmanager notification batch through the 4-stage pipeline."""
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
                outcomes[index] = "bypass"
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
                    recorded = self._ingest(conn, group_key, batch, now)
                    for (index, _), outcome in zip(work, recorded):
                        outcomes[index] = outcome
                    stage = "correlator"
                    views, _ = self._correlate(conn, now)
                    stage = "notifier"
                    self._notify(conn, views, deferred_sends)
                    self._watermark(conn, views, now, deferred_sends)
                finally:
                    conn.close()
                self.metrics.set_ready(True)
            except Exception as exc:
                if isinstance(exc, TelegramError):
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
        """Re-run Correlation, Notifier & Watermark without new alerts (timer, reconciler, DAG reload)."""
        deferred_sends: list = []
        with self._lock:
            self.reload_dag_if_changed()
            now = self.clock.now()
            try:
                conn = self.connect()
                try:
                    self._ensure_hydrated(conn)
                    views, _ = self._correlate(conn, now)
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
                except Exception:
                    log.exception("lỗi vòng hẹn giờ của Engine")

        threading.Thread(target=loop, name="engine-ticker", daemon=True).start()
        return stop

    # -- Stage 0 & 1: Watchdog & Ingest -------------------------------------------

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

    # -- Stage 3 & 4: Notifier & Event-Time Watermark -----------------------------

    def _notify(self, conn, views, deferred_sends: list | None = None) -> None:
        for view in sorted(views, key=lambda v: v.incident_id):
            view.flaps = self._flaps.get(view.incident_id, 0)
            try:
                if view.status == "resolved" and self.notifier.card(conn, view.incident_id) is None:
                    continue
                turns_outage = bool(
                    view.relocated_from
                    and view.relocated_from.startswith(ANOMALY_PREFIX)
                    and view.kind != "anomaly"
                    and view.status != "resolved"
                )
                self.notifier.publish(
                    conn,
                    view.incident_id,
                    view.text(),
                    view.severity,
                    resolved=view.status == "resolved",
                    kind=view.kind,
                    deferred_sends=deferred_sends,
                    root=view.root_cause,
                    root_locked=bool(view.root_locked),
                    ring_on_critical=not turns_outage,
                    reply_markup=view.reply_markup(),
                )
                if turns_outage:
                    self.notifier.announce(
                        conn,
                        view.incident_id,
                        f"‼️ Bất thường #{view.incident_id} thành sự cố [{view.severity.upper()}]: gốc {view.root_cause}",
                        view.severity,
                        deferred_sends=deferred_sends,
                        root=view.root_cause,
                        root_locked=bool(view.root_locked),
                    )
                signals = self._reopened.pop(view.incident_id, None)
                if signals:
                    self.notifier.announce(
                        conn,
                        view.incident_id,
                        f"🔁 Sự cố #{view.incident_id} mở lại: {', '.join(signals)}",
                        view.severity,
                        deferred_sends=deferred_sends,
                        root=view.root_cause,
                        root_locked=bool(view.root_locked),
                    )
            except TelegramError as exc:
                self.metrics.inc_telegram_error(exc.reason)
                log_telegram_error(view.incident_id, exc)
                continue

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
                self.notifier.publish(
                    conn,
                    view.incident_id,
                    view.text(),
                    view.severity,
                    resolved=view.status == "resolved",
                    kind=view.kind,
                    deferred_sends=deferred_sends,
                    root=view.root_cause,
                    root_locked=bool(view.root_locked),
                    reply_markup=view.reply_markup(),
                )
        except Exception as exc:
            log.warning("watermark chưa cập nhật được: %s: %s", type(exc).__name__, exc)

    # -- NOC Lifecycle Delegation (implemented in delivery.noc.NocController) -----

    def apply_operator_action(self, incident_id: int, action: str, actor: str, note: str = ""):
        return self.noc.apply_action(incident_id, action, actor, note=note)

    def handle_telegram_update(self, update: dict) -> bool:
        return self.noc.handle_telegram_update(update)

    def poll_telegram_once(self, timeout: int = 2) -> int:
        return self.noc.poll_once(timeout=timeout)

    def start_telegram_poller(self, poll_timeout: int = 5):
        return self.noc.start_poller(poll_timeout=poll_timeout)
