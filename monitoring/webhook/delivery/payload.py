import json

ZERO_TIME = "0001-01-01T00:00:00Z"
VALID_STATUS = ("firing", "resolved")
MAX_BODY = 1024 * 1024  # 1 MiB, đủ cho một notification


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
