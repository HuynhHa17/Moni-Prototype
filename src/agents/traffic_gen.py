"""Lightweight user-perspective HTTP traffic generator running on VM1.

Sends realistic background GET/POST requests to configured user entrypoints
(Nginx on VM2 and Caddy HTTPS on EC2) so SLO burn-rate and anomaly baselines
reflect real client traffic:
- `diurnal` pattern (default): smooth 24-hour day/night cycle (off-peak night,
  morning & afternoon peaks, midday dip), organic Poisson inter-arrival jitter,
  and brief (~75 s) hourly micro-bursts ("đột biến ngắn") that exercise charts
  and anti-flap guards without firing 10-minute sustained `HttpTrafficAnomaly`
  false alarms during 24–72 h baseline windows.
- `constant` pattern: steady `1 / TRAFFIC_RPS` pacing.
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
    # Primary 24h wave: trough around 02:30 local, broad daytime plateau
    primary = -0.34 * math.cos(2.0 * math.pi * (local_hour - 2.5) / 24.0)
    # Secondary bimodal harmonic: morning (~09:30) and afternoon (~15:30) peaks with slight lunch dip
    bimodal = -0.06 * math.cos(4.0 * math.pi * (local_hour - 12.5) / 24.0)
    return max(0.45, round(1.0 + primary + bimodal, 4))


def micro_burst_multiplier(epoch_s: float, duration_s: float = 75.0) -> float:
    """Deterministic ~75s micro-burst once per hour (1.85x) at a hash-picked offset.

    Avoids hour boundaries by placing the burst inside [300s, 3300s] of each hour.
    """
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
    # Poisson inter-arrival time clamped to avoid extreme stalls or tight spin loops.
    sample = expovariate(max(0.1, rate_rps))
    return max(0.05, min(mean_s * 4.0, sample))


def send_once(
    base_url: str,
    *,
    write_ratio: float = 0.2,
    timeout: float = 5.0,
    rng=random.random,
    urlopen=urllib.request.urlopen,
) -> int:
    is_write = rng() < write_ratio
    url = f"{base_url}/api/items"
    if is_write:
        body = json.dumps({"title": f"synthetic-{int(time.time() * 1000) % 1_000_000}"}).encode("utf-8")
        req = urllib.request.Request(
            url,
            data=body,
            headers={"Content-Type": "application/json", "User-Agent": "moni-traffic-gen/1.1"},
            method="POST",
        )
    else:
        req = urllib.request.Request(
            f"{url}?limit=20",
            headers={"User-Agent": "moni-traffic-gen/1.1"},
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
    write_ratio = max(0.0, min(1.0, float(os.environ.get("TRAFFIC_WRITE_RATIO", "0.2"))))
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
