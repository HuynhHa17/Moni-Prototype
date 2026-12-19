"""Incident & Anomaly Card Presentation, Grafana Loki Links, and NOC Inline Keyboards.

Pure presentation functions: converts an incident ``card`` dictionary into compact Vietnamese
SRE text, builds context-aware Grafana ``moni-logs`` deep links, computes the 5-state NOC
operational stage, and constructs Telegram Inline Keyboard buttons (``ACK`` / ``CLOSE``).
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import os
import urllib.parse

from core.clock import parse_time

SIMULATED_SUFFIX = " (mô phỏng)"
VN_TZ = timezone(timedelta(hours=7))

LOG_DASHBOARD = "/d/moni-logs/logs"
LOG_LOOKBACK_S = 300
LOG_HOST_NODES = {
    "workload-vm2": "workload-vm2",
    "cloud-workload": "cloud-workload",
    "monitoring-vm1": "monitoring-vm1",
    "vpn-tunnel": "cloud-workload",
    "cloud-ingress": "cloud-workload",
    "vm1-uplink": "monitoring-vm1",
}
LOG_SERVICE_OF = {"workload-db": "postgres", "gpu-0": "gpu-sim"}


def text_hash(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


def _names(items) -> str:
    return ", ".join(items) if items else "—"


def _labeler(card: dict):
    """CLN-06: node names of simulated DAG nodes get the suffix ' (mô phỏng)'."""
    simulated = set(card.get("simulated") or ())
    return lambda name: f"{name}{SIMULATED_SUFFIX}" if name in simulated else name


def _format_vn_time(iso_str: str | None) -> str:
    if not iso_str or iso_str == "?":
        return "?"
    try:
        return datetime.fromtimestamp(parse_time(iso_str), tz=VN_TZ).strftime("%d/%m %H:%M:%S (+07)")
    except (TypeError, ValueError, OSError):
        return str(iso_str)


def _format_clock(iso_str: str | None) -> str:
    """HH:MM:SS in Vietnam time (ENG-07 card lines)."""
    text = _format_vn_time(iso_str)
    parts = text.split()
    return parts[1] if len(parts) > 1 else text


def _minutes_between(start: str | None, end: str | None) -> str:
    try:
        return f"{max(0.0, parse_time(end) - parse_time(start)) / 60:.0f}"
    except (TypeError, ValueError):
        return "?"


def _label_signal(label, name: str) -> str:
    """alert@node with the node shown through the card's labeler."""
    alert, sep, node = name.partition("@")
    return f"{alert}@{label(node)}" if sep else name


def log_link(card: dict, grafana_url: str | None = None) -> str | None:
    """Grafana link to the logs of the card's root and impacted services."""
    base = (os.environ.get("GRAFANA_URL", "") if grafana_url is None else grafana_url).strip().rstrip("/")
    root = str(card.get("root_cause") or "")
    if not base or not root or root.startswith("alert:"):
        return None
    try:
        start_ms = int((parse_time(card["t0"]) - LOG_LOOKBACK_S) * 1000)
    except (KeyError, TypeError, ValueError):
        return None
    if card.get("kind") == "anomaly":
        root = root.split(":", 1)[-1]
    if root in LOG_HOST_NODES:
        params = [("var-host", LOG_HOST_NODES[root])]
    else:
        services = []
        for node in [root, *((card.get("blast_radius") or {}).get("impacted") or [])]:
            if node in LOG_HOST_NODES:
                continue
            name = LOG_SERVICE_OF.get(node, node)
            if name not in services:
                services.append(name)
        params = [("var-service", s) for s in services]
    params += [("from", str(start_ms)), ("to", "now")]
    return f"{base}{LOG_DASHBOARD}?{urllib.parse.urlencode(params)}"


def noc_stage_of(card: dict) -> str:
    """NOC-01: 5-state operational lifecycle orthogonal to telemetry status."""
    if card.get("op_closed_at"):
        return "CLOSED"
    resolved = card.get("status") == "resolved"
    if card.get("acked_at"):
        return "INVESTIGATING" if resolved else "ACKNOWLEDGED"
    return "UNACKED_RECOVERED" if resolved else "DETECTED"


def card_reply_markup(card: dict) -> dict | None:
    """Inline Keyboard buttons on Telegram incident cards for 1-click NOC ACK & CLOSE."""
    inc_id = card.get("incident_id")
    if inc_id is None:
        return None
    if card.get("op_closed_at"):
        return {"inline_keyboard": []}
    resolved = card.get("status") == "resolved"
    recovering = bool(card.get("recovering_since"))
    acked = bool(card.get("acked_at"))
    buttons: list[dict] = []
    if not acked:
        buttons.append({"text": "👁 Nhận xử lý (ACK)", "callback_data": f"ack:{inc_id}"})
    if resolved or recovering:
        buttons.append({"text": "🔒 Đóng ca (CLOSE)", "callback_data": f"close:{inc_id}"})
    elif acked:
        buttons.append({"text": "⏳ Chờ hết lỗi để Đóng ca", "callback_data": f"close:{inc_id}"})
    return {"inline_keyboard": [buttons]} if buttons else {"inline_keyboard": []}


def _noc_lines(card: dict) -> list[str]:
    """Render NOC accountability lines once acknowledged/closed, or warn on unacked auto-recovery."""
    lines: list[str] = []
    stage = noc_stage_of(card)
    if stage == "CLOSED":
        who = card.get("op_closed_by") or card.get("acked_by") or "operator"
        ack_part = ""
        if card.get("acked_by") and card.get("acked_at"):
            ack_part = f" (nhận: {card['acked_by']} {_format_clock(card.get('acked_at'))})"
        lines.append(f"• Trực ca NOC: [CLOSED] đã đóng ca bởi {who} lúc {_format_clock(card.get('op_closed_at'))}{ack_part}")
    elif stage == "INVESTIGATING":
        who = card.get("acked_by") or "operator"
        lines.append(
            f"• Trực ca NOC: [INVESTIGATING] {who} đã nhận lúc {_format_clock(card.get('acked_at'))}"
            " · tín hiệu đã hồi phục, chờ bấm Đóng ca (CLOSE)"
        )
    elif stage == "ACKNOWLEDGED":
        who = card.get("acked_by") or "operator"
        lines.append(f"• Trực ca NOC: [ACKNOWLEDGED] {who} đang xử lý (nhận lúc {_format_clock(card.get('acked_at'))})")
    elif stage == "UNACKED_RECOVERED" and card.get("show_noc_warning"):
        lines.append("• Trực ca NOC: [UNACKED_RECOVERED] ⚠️ Tín hiệu tự hồi phục khi CHƯA AI NHẬN CA — cần kiểm tra RCA & Đóng ca!")
    if card.get("op_note"):
        lines.append(f"• Ghi chú RCA: {card['op_note']}")
    return lines


def render_card(card: dict) -> str:
    """Plain text of an incident card (compact SRE layout, no empty-row noise)."""
    severity = (card.get("severity") or "warning").lower()
    if card.get("kind") == "anomaly":
        return _render_anomaly(card, severity)
    label = _labeler(card)
    root = label(card["root_cause"])
    resolved = card.get("status") == "resolved"
    recovering = not resolved and bool(card.get("recovering_since"))
    if resolved:
        head = f"✅ [RESOLVED] Sự cố #{card['incident_id']} — gốc: {root}"
    elif recovering:
        head = f"🟢 [RECOVERING] Sự cố #{card['incident_id']} — gốc: {root}"
    else:
        icon = "🔴" if severity == "critical" else "🟠"
        head = f"{icon} [{severity.upper()}] Sự cố #{card['incident_id']} — gốc: {root}"
    if card.get("flapping"):
        head += " [FLAPPING]"

    lines = [head]
    if str(card.get("root_cause", "")).startswith("alert:"):
        lines.append("• Không khớp topology: nhãn service/host của cảnh báo không có trong DAG "
                     "(kiểm tra rule hoặc inventory)")
    radius = card.get("blast_radius") or {}
    impacted = [label(n) for n in radius.get("impacted") or []]
    degraded = [label(n) for n in radius.get("degraded") or []]
    unknown = [label(n) for n in radius.get("unknown") or []]

    if impacted:
        lines.append(f"• IMPACTED: {', '.join(impacted)}")
    if degraded:
        lines.append(f"• DEGRADED: {', '.join(degraded)}")
    if unknown:
        lines.append(f"• UNKNOWN: {', '.join(unknown)}")

    if card.get("evidence_note"):
        lines.append(f"• Bằng chứng: {card['evidence_note']}")
    precursors = card.get("precursors") or []
    if precursors:
        shown = []
        for item in precursors[:4]:
            name, _, since = str(item).partition(" ")
            shown.append(f"{_label_signal(label, name)} (từ {_format_clock(since)})" if since else name)
        lines.append(f"• Dấu hiệu từ trước: {', '.join(shown)}")
    alerts = card.get("alerts") or []
    if alerts:
        shown = alerts[:6]
        more = f" (+{len(alerts) - len(shown)})" if len(alerts) > len(shown) else ""
        lines.append(f"• Tín hiệu: {', '.join(shown)}{more}")

    if recovering:
        consequences = card.get("consequences") or []
        lines.append(f"• Đang hồi phục từ {_format_clock(card.get('recovering_since'))} · gốc đã ổn sau "
                     f"{_minutes_between(card.get('t0'), card.get('recovering_since'))} phút · còn "
                     f"{len(consequences)} cảnh báo hệ quả: {', '.join(consequences) or '-'}")
    elif resolved:
        if card.get("closed_at"):
            lines.append(f"• Đã đóng {_format_clock(card.get('closed_at'))}")
        if card.get("close_note"):
            lines.append(f"• Ghi chú: {card['close_note']}")
        if card.get("residual"):
            lines.append("• Hệ quả còn đang tự hết (không mở thẻ mới): " + ", ".join(card["residual"]))
    elif not resolved:
        if card.get("root_locked") and card.get("impact_locked"):
            state_txt = "gốc đã chốt · ảnh hưởng đã chốt"
        elif card.get("root_locked"):
            state_txt = "gốc đã chốt · đang theo dõi ảnh hưởng"
        else:
            state_txt = "đang xác nhận gốc & vùng ảnh hưởng"
        if card.get("stabilized_by_timeout"):
            state_txt += " (hết giờ chờ)"
        lines.append(f"• Trạng thái: {state_txt}")

    lines.extend(_noc_lines(card))
    lines.append(f"• Bắt đầu: {_format_vn_time(card.get('t0'))} · DAG {card.get('dag_version', '?')}")
    link = log_link(card)
    if link:
        lines.append(f"• Log: {link}")
    return "\n".join(lines)


def _render_anomaly(card: dict, severity: str) -> str:
    """Card of an anomaly that is not part of any outage: no blast radius."""
    node = _labeler(card)(card["root_cause"].split(":", 1)[-1])
    if card.get("status") == "resolved":
        head = f"✅ [RESOLVED] Bất thường #{card['incident_id']} — tại: {node}"
    else:
        icon = "🟠" if severity == "critical" else "🟡"
        head = f"{icon} [ANOMALY] Bất thường #{card['incident_id']} — tại: {node}"
    if card.get("flapping"):
        head += " [FLAPPING]"
    lines = [head, "• Phạm vi: Bất thường đơn lẻ (không lan truyền theo sơ đồ phụ thuộc)"]
    if card.get("evidence_note"):
        lines.append(f"• Bằng chứng: {card['evidence_note']}")
    alerts = card.get("alerts") or []
    if alerts:
        shown = alerts[:6]
        more = f" (+{len(alerts) - len(shown)})" if len(alerts) > len(shown) else ""
        lines.append(f"• Tín hiệu: {', '.join(shown)}{more}")
    if card.get("flaps"):
        lines.append(f"• Chập chờn: mở lại {card['flaps']} lần trong 30 phút sau khi đóng (sửa thẻ, không reo)")
    if card.get("status") == "resolved" and card.get("close_note"):
        lines.append(f"• Ghi chú: {card['close_note']}")
    lines.extend(_noc_lines(card))
    lines.append(f"• Bắt đầu: {_format_vn_time(card.get('t0'))} · DAG {card.get('dag_version', '?')}")
    link = log_link(card)
    if link:
        lines.append(f"• Log: {link}")
    return "\n".join(lines)
