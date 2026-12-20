"""NOC Operational Incident Lifecycle Controller & Outbound Telegram Bot Poller (NOC-01).

Decouples technical telemetry recovery (``status = 'resolved'``) from human operational
accountability (``DETECTED -> UNACKED_RECOVERED / ACKNOWLEDGED -> INVESTIGATING -> CLOSED``).
Processes operator ``ACK`` / ``CLOSE`` actions from:
1. Telegram Inline Keyboard ``callback_query`` presses;
2. Telegram ``/ack #<id>`` and ``/close #<id> [ghi chú RCA]`` commands via outbound ``getUpdates``;
3. Local HTTP ``POST /incidents/action`` (used by ``./demo.sh ack`` / ``./demo.sh close``).
"""

from __future__ import annotations

import logging
import threading

from core.models import IncidentView, _alert_name
from delivery.cards import noc_stage_of
from delivery.telegram import TelegramError, log_telegram_error
from storage import store

log = logging.getLogger("webhook")


class NocController:
    """Manages NOC operator state transitions and Telegram interactive callbacks for an ``Engine``."""

    def __init__(self, engine) -> None:
        self.engine = engine

    def build_view_from_db(self, conn, inc: dict) -> IncidentView:
        eng = self.engine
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
        simulated = tuple(sorted(nid for nid, node in eng.dag.nodes.items() if node.simulated))
        return IncidentView(
            incident_id=inc["id"],
            root_cause=root,
            root_node=root if root in eng.dag.nodes else None,
            t0=inc["t0"],
            status=inc["status"],
            severity=inc.get("severity") or "warning",
            blast_radius=inc.get("blast_radius") or {},
            alerts=sorted({_alert_name(ep) for ep in linked}),
            root_locked=inc.get("root_locked_at") is not None,
            impact_locked=inc.get("impact_locked_at") is not None,
            stabilized_by_timeout=bool(inc.get("stabilized_by_timeout")),
            dag_version=inc.get("dag_version") or eng.dag.version,
            simulated=simulated,
            recovering_since=inc.get("recovering_since"),
            consequences=consequences,
            closed_at=inc.get("resolved_at"),
            close_note=close_note,
            evidence_note=eng._evidence_notes.get(root, ""),
            precursors=eng._precursors(conn, root, inc["t0"]),
            flaps=eng._flaps.get(inc["id"], 0),
            acked_at=inc.get("acked_at"),
            acked_by=inc.get("acked_by"),
            op_closed_at=inc.get("op_closed_at"),
            op_closed_by=inc.get("op_closed_by"),
            op_note=inc.get("op_note"),
            show_noc_warning=True,
        )

    def apply_action(
        self,
        incident_id: int,
        action: str,
        actor: str,
        note: str = "",
    ) -> tuple[bool, int, str, dict | None]:
        """Execute NOC operator ``ack`` or ``close`` transition with state-machine guard."""
        eng = self.engine
        act = (action or "").strip().lower()
        who = (actor or "").strip() or "noc-operator"
        clean_note = (note or "").strip()
        if act not in ("ack", "close"):
            return False, 400, f"Hành động không hợp lệ: {action!r} (chỉ hỗ trợ 'ack' hoặc 'close')", None

        with eng._lock:
            now_iso = eng._now_text()
            conn = eng.connect()
            try:
                eng._ensure_hydrated(conn)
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
                eng.metrics.set_noc_backlog(unacked_cnt, awaiting_cnt)

                if updated is not None and eng.notifier.card(conn, int(incident_id)) is not None:
                    view = self.build_view_from_db(conn, updated)
                    try:
                        eng.notifier.publish(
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
                        eng.metrics.inc_telegram_error(exc.reason)
                        log_telegram_error(view.incident_id, exc)
            finally:
                conn.close()

        eng.notifier.flush(eng.connect, force=True)
        stage = noc_stage_of(updated) if updated else ""
        if updated is not None:
            updated = dict(updated, noc_stage=stage)
        return True, 200, msg, updated

    @staticmethod
    def telegram_actor(user: dict | None) -> str:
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
        """Process one Telegram ``callback_query`` or ``/ack`` / ``/close`` command securely."""
        eng = self.engine
        expected_chat = str(eng.notifier.chat_id or "").strip()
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
            actor = self.telegram_actor(cb.get("from"))
            ok, _, reply_msg, _ = self.apply_action(int(raw_id), act, actor)
            try:
                eng.notifier.telegram.answer_callback(cb_id, text=reply_msg, show_alert=not ok)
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
            actor = self.telegram_actor(msg.get("from"))
            ok, _, reply_msg, _ = self.apply_action(int(raw_id), cmd[1:], actor, note=note)
            msg_id = msg.get("message_id")
            try:
                eng.notifier.telegram.send(
                    eng.notifier.chat_id,
                    f"{'✅' if ok else '⚠️'} {reply_msg}",
                    reply_to=str(msg_id) if msg_id else None,
                )
            except TelegramError:
                pass
            return ok
        return False

    def poll_once(self, timeout: int = 2) -> int:
        """Fetch and apply pending Telegram Bot updates, persisting ``telegram_update_offset``."""
        eng = self.engine
        if not getattr(eng.notifier.telegram, "real", False):
            return 0
        offset: int | None = None
        try:
            conn = eng.connect()
            try:
                raw_off = store.get_meta(conn, "telegram_update_offset")
                if raw_off and raw_off.isdigit():
                    offset = int(raw_off)
            finally:
                conn.close()
        except Exception:
            offset = None

        updates = eng.notifier.telegram.get_updates(offset=offset, timeout=timeout)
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
                conn = eng.connect()
                try:
                    store.set_meta(conn, "telegram_update_offset", str(next_offset), eng._now_text())
                finally:
                    conn.close()
            except Exception as exc:
                log.warning("không lưu được telegram_update_offset: %s", exc)
        return handled

    def start_poller(self, poll_timeout: int = 5):
        """Run outbound Telegram Bot long-polling in a background daemon thread (NAT/Tailscale safe)."""
        stop = threading.Event()
        if not getattr(self.engine.notifier.telegram, "real", False):
            return stop

        def loop():
            while not stop.is_set():
                try:
                    self.poll_once(timeout=poll_timeout)
                except Exception as exc:
                    log.debug("telegram poller tạm nghỉ sau lỗi: %s", exc)
                    stop.wait(5.0)

        threading.Thread(target=loop, name="telegram-noc-poller", daemon=True).start()
        return stop
