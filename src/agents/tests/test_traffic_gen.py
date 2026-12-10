import importlib.util
import io
import math
from pathlib import Path
import random
import unittest
import urllib.error

HERE = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("traffic_gen", HERE / "traffic_gen.py")
traffic_gen = importlib.util.module_from_spec(spec)
spec.loader.exec_module(traffic_gen)


class FakeResp:
    def __init__(self, status: int = 200) -> None:
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def read(self) -> bytes:
        return b"{}"


class TrafficGenTests(unittest.TestCase):
    def test_parse_targets_skips_placeholders_and_strips_trailing_slash(self):
        raw = "http://CHANGE_ME:8080/app, https://cloud.example.com/, http://192.0.2.21:8080/app/, https://live.cloud.internal/"
        self.assertEqual(
            traffic_gen.parse_targets(raw),
            ["http://192.0.2.21:8080/app", "https://live.cloud.internal"],
        )

    def test_send_once_dispatches_get_and_post_and_survives_errors(self):
        seen = []

        def fake_open(req, timeout=5.0):
            seen.append((req.get_method(), req.full_url))
            return FakeResp(201 if req.get_method() == "POST" else 200)

        self.assertEqual(traffic_gen.send_once("https://live.cloud.internal", rng=lambda: 0.40, urlopen=fake_open), 200)
        self.assertEqual(traffic_gen.send_once("https://live.cloud.internal", rng=lambda: 0.95, urlopen=fake_open), 200)
        self.assertEqual(traffic_gen.send_once("https://live.cloud.internal", rng=lambda: 0.05, urlopen=fake_open), 201)
        self.assertEqual(seen[0], ("GET", "https://live.cloud.internal/api/products?limit=20"))
        self.assertEqual(seen[1], ("GET", "https://live.cloud.internal/api/orders?limit=10"))
        self.assertEqual(seen[2], ("POST", "https://live.cloud.internal/api/orders"))

        def fail_502(req, timeout=5.0):
            raise urllib.error.HTTPError(req.full_url, 502, "Bad Gateway", {}, io.BytesIO(b"err"))

        self.assertEqual(traffic_gen.send_once("https://live.cloud.internal", urlopen=fail_502), 502)
        self.assertEqual(
            traffic_gen.send_once("https://live.cloud.internal", urlopen=lambda *_a, **_k: (_ for _ in ()).throw(OSError("down"))),
            0,
        )

    def test_diurnal_curve_has_peak_offpeak_and_micro_bursts(self):
        # 2026-12-10 00:00:00 UTC -> 07:00 UTC+7
        base_utc = 1796860800
        # 02:30 local (UTC+7) -> 19:30 previous UTC day
        night_epoch = base_utc - int(4.5 * 3600)
        # 15:30 local (UTC+7) -> 08:30 UTC
        afternoon_epoch = base_utc + int(8.5 * 3600)

        night_mult = traffic_gen.diurnal_multiplier(night_epoch, tz_offset_hours=7.0)
        peak_mult = traffic_gen.diurnal_multiplier(afternoon_epoch, tz_offset_hours=7.0)
        self.assertLess(night_mult, 0.75)
        self.assertGreater(peak_mult, 1.30)

        # Every hour contains exactly one 75-second micro-burst window (multiplier 1.85)
        burst_seconds = sum(
            1 for sec in range(0, 3600, 15)
            if traffic_gen.micro_burst_multiplier(base_utc + sec) > 1.5
        )
        self.assertEqual(burst_seconds, 5)  # 75s / 15s = 5 evaluation ticks

        # Constant mode ignores diurnal/burst variations
        self.assertEqual(traffic_gen.effective_rps(1.5, night_epoch, pattern="constant"), 1.5)
        self.assertEqual(traffic_gen.next_interval(2.0, pattern="constant"), 0.5)

    def test_diurnal_baseline_does_not_fire_false_http_traffic_anomaly_over_48h(self):
        """Simulate 48h at 15s Prometheus evaluation steps and verify HttpTrafficAnomaly stays 0."""
        rng = random.Random(42)
        step = 15
        total_steps = (48 * 3600) // step  # 11,520 steps
        t0 = 1796860800
        # Instantaneous 15s request rates with realistic Poisson count noise
        inst_rates = []
        for idx in range(total_steps):
            ts = t0 + idx * step
            lam = traffic_gen.effective_rps(1.2, ts, pattern="diurnal", tz_offset_hours=7.0) * step
            # Approximate Poisson count with normal/clamped draw for speed & determinism
            cnt = max(0.0, round(rng.gauss(lam, math.sqrt(lam))))
            inst_rates.append(cnt / step)

        # Compute rate5m (20 steps), avg5m (20 steps of rate5m), and 6h baseline offset 10m (1440 steps ending 40 steps ago)
        rate5m = []
        for idx in range(total_steps):
            lo = max(0, idx - 19)
            rate5m.append(sum(inst_rates[lo : idx + 1]) / (idx - lo + 1))

        avg5m = []
        for idx in range(total_steps):
            lo = max(0, idx - 19)
            avg5m.append(sum(rate5m[lo : idx + 1]) / (idx - lo + 1))

        consecutive_firing = 0
        max_consecutive_firing = 0
        for idx in range(1480, total_steps):
            window = rate5m[idx - 40 - 1440 : idx - 40]
            mean6h = sum(window) / len(window)
            var6h = sum((x - mean6h) ** 2 for x in window) / len(window)
            std6h = max(0.05, math.sqrt(var6h))
            cur = avg5m[idx]
            z = (cur - mean6h) / std6h
            cond = abs(z) > 3.0 and abs(cur - mean6h) > 0.5 * mean6h and mean6h > 0.2
            if cond:
                consecutive_firing += 1
                max_consecutive_firing = max(max_consecutive_firing, consecutive_firing)
            else:
                consecutive_firing = 0

        # HttpTrafficAnomaly requires `for: 10m` (40 consecutive 15s steps).
        self.assertLess(max_consecutive_firing, 40, f"Baseline triggered sustained anomaly ({max_consecutive_firing} steps)")


if __name__ == "__main__":
    unittest.main()
