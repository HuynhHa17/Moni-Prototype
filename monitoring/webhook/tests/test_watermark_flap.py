"""PR 2a: clock, watermark, flap dampener and TTL forecaster."""

import io
import json
import pathlib
import sys
import unittest
import urllib.error

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1]))
from core import dag as dagmod  # noqa: E402
from core.clock import SimulatedClock, format_time, parse_time  # noqa: E402
from core.flap import FlapDampener  # noqa: E402
from core.ttl_forecaster import TtlForecaster, format_ttl  # noqa: E402
from core.watermark import (  # noqa: E402
    OOB, PROMETHEUS, IncidentClock, Watermarks, branch_sources, max_propagation,
)

T0 = parse_time("2026-12-10T09:00:00Z")


def topology():
    """DC branch (SNMP/Redfish) beside an unrelated cloud branch (Prometheus via the tunnel)."""
    return dagmod.load_topology({"nodes": [
        {"id": "ups-a", "kind": "ups"},
        {"id": "pdu-a", "kind": "pdu", "depends_on": ["ups-a"], "propagation_delay": 10},
        {"id": "dc01-srv01", "kind": "server", "depends_on": ["pdu-a"], "propagation_delay": 20},
        {"id": "web", "depends_on": ["dc01-srv01"]},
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
        self.marks = Watermarks()

    def test_branch_sources_and_max_propagation(self):
        self.assertEqual(branch_sources(self.dag, "ups-a"), {OOB, PROMETHEUS})
        self.assertEqual(branch_sources(self.dag, "cloud-workload"), {PROMETHEUS})
        self.assertEqual(max_propagation(self.dag, "ups-a"), 30)

    def test_dc_incident_waits_for_the_snmp_lag(self):
        """Section 3.2: a lab incident waits at most the 90 s SNMP lag."""
        incident = IncidentClock.for_root(self.dag, "ups-a", T0, self.marks)
        self.assertEqual(incident.timeout, 180)  # 2 x max L over {prometheus 30, oob 90}
        for source in (PROMETHEUS, OOB):
            self.marks.set_alive(source, True)
        self.marks.observe(OOB, T0)

        lock = incident.check(self.marks, T0 + 60)
        self.assertFalse(lock.root_locked)  # SNMP mark = T0 + 60 - 90 < T0
        lock = incident.check(self.marks, T0 + 90)
        self.assertTrue(lock.root_locked)
        self.assertFalse(lock.impact_locked)  # needs t0 + D = T0 + 30
        lock = incident.check(self.marks, T0 + 120)
        self.assertTrue(lock.impact_locked)
        self.assertFalse(lock.stabilized_by_timeout)

    def test_stuck_source_locks_by_timeout_after_t_max(self):
        incident = IncidentClock.for_root(self.dag, "ups-a", T0, self.marks)
        self.marks.set_alive(PROMETHEUS, True)
        self.marks.observe(OOB, T0 - 30)
        self.marks.set_alive(OOB, False)  # up == 0: its mark stands still at T0 - 120
        self.assertFalse(incident.check(self.marks, T0 + 179).root_locked)
        lock = incident.check(self.marks, T0 + 180)
        self.assertTrue(lock.root_locked)
        self.assertTrue(lock.stabilized_by_timeout)
        self.assertFalse(lock.impact_locked)
        self.assertTrue(incident.check(self.marks, T0 + 30 + 180).impact_locked)

    def test_timeout_is_capped_at_ten_minutes(self):
        marks = Watermarks({PROMETHEUS: 30, OOB: 900})
        incident = IncidentClock.for_root(self.dag, "ups-a", T0, marks)
        self.assertEqual(incident.timeout, 600)

    def test_unknown_source_is_never_assumed_caught_up(self):
        self.assertIsNone(self.marks.mark({OOB}, T0))
        with self.assertRaises(KeyError):
            self.marks.observe("snmp", T0)


class FlapTests(unittest.TestCase):
    def test_third_change_within_ten_minutes_is_flapping(self):
        flap = FlapDampener()
        self.assertFalse(flap.record("fp", "firing", T0))
        self.assertFalse(flap.record("fp", "resolved", T0 + 60))   # change 1
        self.assertFalse(flap.record("fp", "firing", T0 + 120))    # change 2
        self.assertFalse(flap.record("fp", "firing", T0 + 130))    # repeat, not a change
        self.assertTrue(flap.record("fp", "resolved", T0 + 180))   # change 3
        self.assertEqual(flap.label("fp", T0 + 200), "[FLAPPING]")
        self.assertFalse(flap.is_flapping("fp", T0 + 60 + 600))   # first change aged out
        self.assertEqual(flap.label("fp", T0 + 60 + 600), "")

    def test_changes_spread_over_more_than_the_window_do_not_flap(self):
        flap = FlapDampener()
        flap.record("fp", "firing", T0)
        for i, state in enumerate(["resolved", "firing", "resolved", "firing"], 1):
            self.assertFalse(flap.record("fp", state, T0 + i * 301))

    def test_keys_are_independent(self):
        flap = FlapDampener(threshold=2)
        flap.record("a", "firing", T0)
        flap.record("a", "resolved", T0 + 1)
        self.assertTrue(flap.record("a", "firing", T0 + 2))
        self.assertFalse(flap.is_flapping("b", T0 + 2))


class TtlForecasterTests(unittest.TestCase):
    VECTOR = {"status": "success", "data": {"resultType": "vector", "result": [
        {"metric": {"ups": "ups-a"}, "value": [T0, "1260"]},
        {"metric": {"ups": "ups-a"}, "value": [T0, "1500"]},
    ]}}

    def test_smallest_sample_is_the_ttl(self):
        seen = []
        forecaster = TtlForecaster("http://prometheus:9090", opener=opener_returning(self.VECTOR, seen))
        self.assertEqual(forecaster.query('ups_battery_runtime_seconds{ups="ups-a"}'), 1260)
        self.assertIn("/api/v1/query?query=ups_battery_runtime_seconds", seen[0])

    def test_failures_degrade_to_unknown_ttl(self):
        cases = [
            opener_raising(urllib.error.URLError("connection refused")),
            opener_raising(TimeoutError("timed out")),
            opener_returning({"status": "error", "error": "parse error"}),
            opener_returning({"status": "success", "data": {"resultType": "vector", "result": []}}),
            opener_returning({"status": "success", "data": {"resultType": "vector", "result": [
                {"value": [T0, "NaN"]}]}}),
        ]
        for opener in cases:
            with self.subTest(opener=opener):
                self.assertIsNone(TtlForecaster("http://prometheus:9090", opener=opener).query("x"))
        self.assertIsNone(TtlForecaster("").query("x"))  # not configured
        node = dagmod.Node(id="pdu-a")
        self.assertIsNone(TtlForecaster("http://p:9090", opener=opener_returning(self.VECTOR)).ttl_for(node))

    def test_format(self):
        self.assertEqual(format_ttl(None), "TTL = ?")
        self.assertEqual(format_ttl(750), "TTL = 12m30s")
        self.assertEqual(format_ttl(3900), "TTL = 1h05m")
        self.assertEqual(format_ttl(42), "TTL = 42s")


if __name__ == "__main__":
    unittest.main()
