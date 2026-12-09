"""Lightweight user-perspective HTTP traffic generator running on VM1.

Sends steady background GET/POST requests to configured user entrypoints
(Nginx on VM2 and Caddy HTTPS on EC2) so SLO burn-rate and anomaly baselines
always reflect real client traffic, including errors when a target fails.
"""

from __future__ import annotations

import json
import os
import random
import signal
import sys
import time
import urllib.error
import urllib.request

PLACEHOLDERS = ("CHANGE_ME", "example.com")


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
            headers={"Content-Type": "application/json", "User-Agent": "moni-traffic-gen/1.0"},
            method="POST",
        )
    else:
        req = urllib.request.Request(
            f"{url}?limit=20",
            headers={"User-Agent": "moni-traffic-gen/1.0"},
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
    rps = max(0.1, min(20.0, float(os.environ.get("TRAFFIC_RPS", "1.0"))))
    write_ratio = max(0.0, min(1.0, float(os.environ.get("TRAFFIC_WRITE_RATIO", "0.2"))))
    interval = 1.0 / rps

    stop = False

    def _on_signal(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _on_signal)
    signal.signal(signal.SIGINT, _on_signal)

    targets = parse_targets(raw_targets)
    sys.stdout.write(
        json.dumps({"msg": "traffic_gen_started", "targets": targets, "rps": rps, "write_ratio": write_ratio})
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
        for base_url in targets:
            if stop:
                break
            code = send_once(base_url, write_ratio=write_ratio)
            counts[base_url] = counts.get(base_url, 0) + 1
            if code == 0 or code >= 500:
                errors[base_url] = errors.get(base_url, 0) + 1
        now = time.monotonic()
        if now - last_report >= 60.0:
            sys.stdout.write(json.dumps({"msg": "traffic_gen_summary", "requests": counts, "errors": errors}) + "\n")
            sys.stdout.flush()
            last_report = now
        sleep_for = max(0.05, interval - (time.monotonic() - started))
        time.sleep(sleep_for)

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
