"""Send a bounded number of HTTP GET requests at a fixed rate and summarise the results.

Used in lab tests (SVC-02) to create success and error traffic through Nginx.
Hard limits keep the load small: at most 2000 requests and 20 requests per second.
Uses only Python's standard library.
"""

from __future__ import annotations

import argparse
from collections import Counter
from datetime import datetime, timezone
import sys
import time
import urllib.error
import urllib.request

MAX_REQUESTS = 2000
MAX_RATE = 20.0


def bounded_int(raw: str) -> int:
    value = int(raw)
    if not 1 <= value <= MAX_REQUESTS:
        raise argparse.ArgumentTypeError(f"must be from 1 to {MAX_REQUESTS}")
    return value


def bounded_rate(raw: str) -> float:
    value = float(raw)
    if not 0 < value <= MAX_RATE:
        raise argparse.ArgumentTypeError(f"must be above 0 and at most {MAX_RATE:g}")
    return value


def http_url(raw: str) -> str:
    if not raw.startswith(("http://", "https://")):
        raise argparse.ArgumentTypeError("must start with http:// or https://")
    return raw


def fetch(url: str, timeout: float) -> str:
    """Return the HTTP status code as text, or an error name when no response arrived."""
    try:
        with urllib.request.urlopen(url, timeout=timeout) as response:
            response.read()
            return str(response.status)
    except urllib.error.HTTPError as exc:
        return str(exc.code)
    except (urllib.error.URLError, TimeoutError, OSError) as exc:
        reason = getattr(exc, "reason", exc)
        return f"error:{type(reason).__name__}"


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    index = min(len(ordered) - 1, max(0, round(fraction * (len(ordered) - 1))))
    return ordered[index]


def run(url: str, requests: int, rate: float, timeout: float) -> tuple[Counter, list[float]]:
    interval = 1.0 / rate
    statuses: Counter = Counter()
    latencies: list[float] = []
    start = time.monotonic()
    for number in range(requests):
        delay = start + number * interval - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        sent = time.monotonic()
        statuses[fetch(url, timeout)] += 1
        latencies.append(time.monotonic() - sent)
    return statuses, latencies


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", type=http_url, required=True)
    parser.add_argument("--requests", type=bounded_int, default=100)
    parser.add_argument("--rate", type=bounded_rate, default=5.0, help="requests per second")
    parser.add_argument("--timeout", type=float, default=5.0, help="seconds per request")
    args = parser.parse_args(argv)

    utc = lambda: datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    print(f"start={utc()} url={args.url} requests={args.requests} rate={args.rate:g}/s")
    statuses, latencies = run(args.url, args.requests, args.rate, args.timeout)
    print(f"end={utc()}")
    for status, count in sorted(statuses.items()):
        print(f"status={status} count={count}")
    print(f"latency_p50={percentile(latencies, 0.5):.3f}s latency_p95={percentile(latencies, 0.95):.3f}s")
    return 0


if __name__ == "__main__":
    sys.exit(main())
