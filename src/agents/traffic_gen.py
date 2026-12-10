"""Lightweight user-perspective HTTP traffic generator running on VM1 (OPS-01).

Sends realistic diurnal GET/POST requests to the Hybrid Shoe Shop public HTTPS
entrypoint on EC2 Caddy (`TRAFFIC_TARGETS`, e.g. `https://cloud.example.com`):
- Reads (`1 - TRAFFIC_WRITE_RATIO`): `GET /api/products?limit=20`,
  `GET /api/products/{1..50}`, and `GET /api/orders?limit=10`.
- Writes (`TRAFFIC_WRITE_RATIO`): `POST /api/orders` (`order-api` -> `catalog-api`
  stock reserve -> `payment-mock` -> PostgreSQL on VM2 over Tailscale).
"""

from __future__ import annotations

import hashlib
import json
import math
import os
import random
import signal
import sys
import time
import urllib.error
import urllib.request

PLACEHOLDERS = ("CHANGE_ME", "example.com")
VALID_PATTERNS = ("diurnal", "constant")
SHOE_COUNT = 50


def parse_targets(raw: str) -> list[str]:
    targets: list[str] = []
    for item in (raw or "").split(","):
        url = item.strip().rstrip("/")
        if not url:
            continue
        if not url.startswith(("http://", "https://")):
            continue
        if any(marker in url for marker in PLACEHOLDERS):
            continue
        targets.append(url)
    return targets


def diurnal_multiplier(epoch_s: float, tz_offset_hours: float = 7.0) -> float:
    """Smooth 24h day/night traffic multiplier (mean ~1.0, night ~0.65x, peak ~1.38x)."""
    local_hour = ((epoch_s / 3600.0) + tz_offset_hours) % 24.0
    primary = -0.34 * math.cos(2.0 * math.pi * (local_hour - 2.5) / 24.0)
    bimodal = -0.06 * math.cos(4.0 * math.pi * (local_hour - 12.5) / 24.0)
    return max(0.45, round(1.0 + primary + bimodal, 4))


def micro_burst_multiplier(epoch_s: float, duration_s: float = 75.0) -> float:
    """Deterministic ~75s micro-burst once per hour (1.85x) at a hash-picked offset."""
    hour_bucket = int(epoch_s // 3600)
    sec_in_hour = epoch_s - (hour_bucket * 3600)
    digest = hashlib.sha256(f"moni-burst-{hour_bucket}".encode("ascii")).digest()
    start_sec = 300 + (int.from_bytes(digest[:4], "big") % 2900)
    if start_sec <= sec_in_hour < start_sec + duration_s:
        return 1.85
    return 1.0


def effective_rps(
    base_rps: float,
    epoch_s: float,
    *,
    pattern: str = "diurnal",
    tz_offset_hours: float = 7.0,
) -> float:
    if pattern == "constant":
        return max(0.1, min(30.0, base_rps))
    mult = diurnal_multiplier(epoch_s, tz_offset_hours=tz_offset_hours) * micro_burst_multiplier(epoch_s)
    return max(0.1, min(30.0, base_rps * mult))


def next_interval(
    rate_rps: float,
    *,
    pattern: str = "diurnal",
    expovariate=random.expovariate,
) -> float:
    mean_s = 1.0 / max(0.1, rate_rps)
    if pattern == "constant":
        return mean_s
    sample = expovariate(max(0.1, rate_rps))
    return max(0.05, min(mean_s * 4.0, sample))


def send_once(
    base_url: str,
    *,
    write_ratio: float = 0.25,
    timeout: float = 5.0,
    rng=random.random,
    urlopen=urllib.request.urlopen,
) -> int:
    draw = rng()
    if draw < write_ratio:
        # Full hybrid transaction: order-api -> catalog-api -> payment-mock -> VM2 Postgres
        product_id = (int(time.time() * 1000) % SHOE_COUNT) + 1
        body = json.dumps({"product_id": product_id, "qty": 1}).encode("utf-8")
        req = urllib.request.Request(
            f"{base_url}/api/orders",
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "moni-traffic-gen/2.0"},
            method="POST",
        )
    else:
        # Mix catalog browsing (/api/products, /api/products/{id}) and order listing (/api/orders)
        read_span = max(1e-6, 1.0 - write_ratio)
        rel = (draw - write_ratio) / read_span
        if rel < 0.55:
            path = "/api/products?limit=20"
        elif rel < 0.85:
            product_id = (int(time.time() * 1000) % SHOE_COUNT) + 1
            path = f"/api/products/{product_id}"
        else:
            path = "/api/orders?limit=10"
        req = urllib.request.Request(
            f"{base_url}{path}",
            headers={"User-Agent": "moni-traffic-gen/2.0"},
            method="GET",
        )
    try:
        with urlopen(req, timeout=timeout) as resp:
            resp.read()
            return int(resp.status)
    except urllib.error.HTTPError as exc:
        try:
            exc.read()
        except Exception:
            pass
        return int(exc.code)
    except Exception:
        return 0


def main() -> int:
    raw_targets = os.environ.get("TRAFFIC_TARGETS", "")
    base_rps = max(0.1, min(20.0, float(os.environ.get("TRAFFIC_RPS", "1.2"))))
    write_ratio = max(0.0, min(1.0, float(os.environ.get("TRAFFIC_WRITE_RATIO", "0.25"))))
    pattern = os.environ.get("TRAFFIC_PATTERN", "diurnal").strip().lower()
    if pattern not in VALID_PATTERNS:
        pattern = "diurnal"
    tz_offset = float(os.environ.get("TRAFFIC_TZ_OFFSET_HOURS", "7.0"))

    stop = False

    def _on_signal(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    targets = parse_targets(raw_targets)
    sys.stdout.write(
        json.dumps(
            {
                "msg": "traffic_gen_started",
                "targets": targets,
                "base_rps": base_rps,
                "pattern": pattern,
                "tz_offset_hours": tz_offset,
                "write_ratio": write_ratio,
            }
        )
        + "\n"
    )
    sys.stdout.flush()

    counts: dict[str, int] = {}
    errors: dict[str, int] = {}
    last_report = time.monotonic()

    while not stop:
        targets = parse_targets(os.environ.get("TRAFFIC_TARGETS", ""))
        if not targets:
            time.sleep(5.0)
            continue
        started = time.monotonic()
        now_epoch = time.time()
        cur_rps = effective_rps(base_rps, now_epoch, pattern=pattern, tz_offset_hours=tz_offset)
        for base_url in targets:
            if stop:
                break
            code = send_once(base_url, write_ratio=write_ratio)
            counts[base_url] = counts.get(base_url, 0) + 1
            if code == 0 or code >= 500:
                errors[base_url] = errors.get(base_url, 0) + 1
        now = time.monotonic()
        if now - last_report >= 60.0:
            sys.stdout.write(
                json.dumps(
                    {
                        "msg": "traffic_gen_summary",
                        "effective_rps": round(cur_rps, 3),
                        "requests": counts,
                        "errors": errors,
                    }
                )
                + "\n"
            )
            sys.stdout.flush()
            last_report = now
        target_gap = next_interval(cur_rps, pattern=pattern)
        sleep_for = max(0.05, target_gap - (time.monotonic() - started))
        time.sleep(sleep_for)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
