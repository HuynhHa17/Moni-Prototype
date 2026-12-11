"""PR 2a: clock and watermark."""

import io
import json
import pathlib
import sys
import unittest
import urllib.error

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core import dag as dagmod  # noqa: E402
from core.clock import SimulatedClock, format_time, parse_time  # noqa: E402
from core.watermark import (  # noqa: E402
    PROMETHEUS, IncidentClock, Watermarks, branch_sources, max_propagation,
)

T0 = parse_time("2026-12-10T09:00:00Z")
SLOW = "slow"   # a second telemetry source with a longer lag, declared per node (source: slow)


def topology():
    """A branch read from the slow source beside an unrelated cloud branch (Prometheus via the tunnel)."""
    return dagmod.load_topology({"nodes": [
        {"id": "feed-a", "kind": "power", "source": SLOW},
        {"id": "rail-a", "kind": "power", "source": SLOW, "depends_on": ["feed-a"], "propagation_delay": 10},
        {"id": "srv-01", "kind": "host", "source": SLOW, "depends_on": ["rail-a"], "propagation_delay": 20},
        {"id": "web", "depends_on": ["srv-01"]},
        {"id": "vpn-tunnel"},
        {"id": "cloud-workload", "kind": "cloud-vm", "observed_via": ["vpn-tunnel"]},
    ]})


class FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def opener_returning(payload, seen=None):
    def opener(request, timeout=None):
        if seen is not None:
            seen.append(request)
        return FakeResponse(json.dumps(payload).encode("utf-8"))
    return opener


def opener_raising(exc):
    def opener(request, timeout=None):
        raise exc
    return opener


class ClockTests(unittest.TestCase):
    def test_simulated_clock_moves_only_forward(self):
        clock = SimulatedClock("2026-12-10T09:00:00Z")
        self.assertEqual(clock.now(), T0)
        clock.sleep(90)
        self.assertEqual(format_time(clock.now()), "2026-12-10T09:01:30.000Z")
        with self.assertRaises(ValueError):
            clock.set(T0)
        with self.assertRaises(ValueError):
            parse_time("2026-12-10T09:00:00")


class WatermarkTests(unittest.TestCase):
    def setUp(self):
        self.dag = topology()
        self.marks = Watermarks({PROMETHEUS: 30, SLOW: 90})

    def test_branch_sources_and_max_propagation(self):
        self.assertEqual(branch_sources(self.dag, "feed-a"), {SLOW, PROMETHEUS})
        self.assertEqual(branch_sources(self.dag, "cloud-workload"), {PROMETHEUS})
        self.assertEqual(max_propagation(self.dag, "feed-a"), 30)

    def test_incident_waits_for_the_slowest_source_of_its_branch(self):
        """Section 3.2: an incident waits for the 90 s lag of the slow source of its branch."""
        incident = IncidentClock.for_root(self.dag, "feed-a", T0, self.marks)
        self.assertEqual(incident.timeout, 180)  # 2 x max L over {prometheus 30, slow 90}
        for source in (PROMETHEUS, SLOW):
            self.marks.set_alive(source, True)
        self.marks.observe(SLOW, T0)

        lock = incident.check(self.marks, T0 + 60)
        self.assertFalse(lock.root_locked)  # slow mark = T0 + 60 - 90 < T0
        lock = incident.check(self.marks, T0 + 90)
        self.assertTrue(lock.root_locked)
        self.assertFalse(lock.impact_locked)  # needs t0 + D = T0 + 30
        lock = incident.check(self.marks, T0 + 120)
        self.assertTrue(lock.impact_locked)
        self.assertFalse(lock.stabilized_by_timeout)

    def test_stuck_source_locks_by_timeout_after_t_max(self):
        incident = IncidentClock.for_root(self.dag, "feed-a", T0, self.marks)
        self.marks.set_alive(PROMETHEUS, True)
        self.marks.observe(SLOW, T0 - 30)
        self.marks.set_alive(SLOW, False)  # up == 0: its mark stands still at T0 - 120
        self.assertFalse(incident.check(self.marks, T0 + 179).root_locked)
        lock = incident.check(self.marks, T0 + 180)
        self.assertTrue(lock.root_locked)
        self.assertTrue(lock.stabilized_by_timeout)
        self.assertFalse(lock.impact_locked)
        self.assertTrue(incident.check(self.marks, T0 + 30 + 180).impact_locked)

    def test_timeout_is_capped_at_ten_minutes(self):
        marks = Watermarks({PROMETHEUS: 30, SLOW: 900})
        incident = IncidentClock.for_root(self.dag, "feed-a", T0, marks)
        self.assertEqual(incident.timeout, 600)

    def test_unknown_source_is_never_assumed_caught_up(self):
        self.assertIsNone(self.marks.mark({SLOW}, T0))
        with self.assertRaises(KeyError):
            self.marks.observe("not-a-source", T0)


if __name__ == "__main__":
    unittest.main()
