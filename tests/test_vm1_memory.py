"""L63 & ML-01: memory caps on VM1 (5+ GiB) fit the machine and what each service really uses.

Measured 18/12 21:00 (docker stats, after 2 days up): cloudwatch-exporter 125.8/128 MiB
(Java, one burst from an OOM kill), Prometheus 72/1024 MiB, Grafana 205/512, Loki 152/512.
VM1 was raised from 4 GiB to 5+ GiB (~4880 MiB usable in `free -m`, leaving ~400 MiB for OS,
Docker and Tailscale) so `moni-ml` gets a 256 MiB cap without squeezing Loki or Prometheus.
"""

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
COMPOSE = (ROOT / "deploy/vm1-monitoring/compose.yaml").read_text(encoding="utf-8")
VM1_MIB = 4880
OS_RESERVE_MIB = 400


def caps() -> dict:
    out = {}
    for block in re.split(r"\n  (?=[A-Za-z0-9_-]+:\n)", COMPOSE.split("\nservices:\n", 1)[1].split("\nvolumes:\n", 1)[0]):
        name = block.split(":", 1)[0].strip()
        m = re.search(r"\n    mem_limit: (\d+)([mg])\b", block)
        if m:
            out[name] = int(m.group(1)) * (1024 if m.group(2) == "g" else 1)
    return out


class Vm1MemoryTests(unittest.TestCase):
    def test_caps_leave_room_for_the_os(self):
        total = sum(caps().values())
        self.assertLessEqual(total, VM1_MIB - OS_RESERVE_MIB, caps())

    def test_cloudwatch_exporter_has_twice_what_it_uses(self):
        self.assertGreaterEqual(caps()["cloudwatch-exporter"], 256)

    def test_every_service_is_capped(self):
        names = re.findall(r"\n  ([A-Za-z0-9_-]+):\n    image:", COMPOSE)
        self.assertEqual(sorted(set(names) - set(caps())), [])


if __name__ == "__main__":
    unittest.main()
