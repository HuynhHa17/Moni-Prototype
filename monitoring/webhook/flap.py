"""Flap dampener (spec v12, section 4, layer 3).

Prometheus already smooths each series (hysteresis, N-of-K). The Engine only
handles flapping across open/close cycles: from the 3rd state change within
10 minutes, a key (an alert fingerprint or an incident root) is marked
``[FLAPPING]`` and its updates are folded into one card instead of a new
message per flip. The mark clears once fewer than 3 changes remain in the
window.
"""

from __future__ import annotations

from collections import deque

WINDOW = 600.0
THRESHOLD = 3


class FlapDampener:
    def __init__(self, window: float = WINDOW, threshold: int = THRESHOLD):
        if threshold < 2:
            raise ValueError("threshold must be at least 2 state changes")
        self.window = float(window)
        self.threshold = int(threshold)
        self._changes: dict[str, deque] = {}
        self._last_state: dict[str, str] = {}
        self._flapping: set[str] = set()

    def _prune(self, key: str, now: float) -> deque:
        changes = self._changes.setdefault(key, deque())
        while changes and now - changes[0] >= self.window:
            changes.popleft()
        return changes

    def record(self, key: str, state: str, now: float) -> bool:
        """Report the current state (``firing`` / ``resolved``) of a key.

        Only a change from the last reported state counts. Returns True when
        this call turns the key into flapping.
        """
        changes = self._prune(key, now)
        previous = self._last_state.get(key)
        self._last_state[key] = state
        if previous is not None and previous != state:
            changes.append(now)
        was = key in self._flapping
        if len(changes) >= self.threshold:
            self._flapping.add(key)
        else:
            self._flapping.discard(key)
        return not was and key in self._flapping

    def is_flapping(self, key: str, now: float) -> bool:
        changes = self._prune(key, now)
        if len(changes) < self.threshold:
            self._flapping.discard(key)
        return key in self._flapping

    def changes(self, key: str, now: float) -> int:
        return len(self._prune(key, now))

    def label(self, key: str, now: float) -> str:
        return "[FLAPPING]" if self.is_flapping(key, now) else ""
