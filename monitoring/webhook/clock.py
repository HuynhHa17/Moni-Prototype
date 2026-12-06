"""Injectable clocks for the Engine.

Engine code never calls ``time.time()`` directly: it receives a clock, so
unit tests can fast-forward with ``SimulatedClock`` while evaluation runs
use ``RealClock`` at 1x (spec v12, section 6.1 rule 4). Times are epoch
seconds as float.
"""

from __future__ import annotations

from datetime import datetime, timezone
import threading
import time


class RealClock:
    def now(self) -> float:
        return time.time()

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            time.sleep(seconds)


class SimulatedClock:
    """A clock that only moves when told to. ``sleep`` advances it instantly."""

    def __init__(self, start: float | str = 0.0):
        self._now = parse_time(start) if isinstance(start, str) else float(start)
        self._lock = threading.Lock()

    def now(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> float:
        if seconds < 0:
            raise ValueError("a simulated clock cannot go backwards")
        with self._lock:
            self._now += seconds
            return self._now

    def set(self, when: float | str) -> float:
        target = parse_time(when) if isinstance(when, str) else float(when)
        with self._lock:
            if target < self._now:
                raise ValueError("a simulated clock cannot go backwards")
            self._now = target
            return self._now

    def sleep(self, seconds: float) -> None:
        if seconds > 0:
            self.advance(seconds)


def parse_time(value: str) -> float:
    """ISO 8601 (``2026-12-10T09:00:00Z`` or with offset) to epoch seconds."""
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        raise ValueError(f"timestamp without timezone: {value}")
    return parsed.timestamp()


def format_time(epoch: float) -> str:
    """Epoch seconds to ISO 8601 UTC with milliseconds, like Alertmanager's startsAt."""
    stamp = datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="milliseconds")
    return stamp.replace("+00:00", "Z")
