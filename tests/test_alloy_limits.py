"""L8: Alloy memory limits sized from lab measurements (11/12 17:20)."""

from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
EXPECTED = {
    "deploy/vm1-monitoring/compose.yaml": "256m",  # used 99/128 MiB
    "deploy/vm2-workload/compose.yaml": "256m",    # used 92/128 MiB, fired ContainerHighMemory #55
    "deploy/ec2-cloud/compose.yaml": "192m",       # used 65/128 MiB, EC2 has ~430 MB usable
}


def alloy_mem_limit(compose: str) -> str:
    block = compose[compose.index("\n  alloy:\n"):]
    nxt = re.search(r"\n  [A-Za-z0-9_-]+:\n", block[1:])
    block = block[:nxt.start() + 1] if nxt else block
    return re.search(r"\n    mem_limit: (\S+)", block).group(1)


class AlloyLimitTests(unittest.TestCase):
    def test_l8_alloy_mem_limit_per_host(self):
        for path, limit in EXPECTED.items():
            with self.subTest(compose=path):
                self.assertEqual(alloy_mem_limit((ROOT / path).read_text(encoding="utf-8")), limit)

    def test_l8_container_high_memory_threshold_stays_70_percent(self):
        rules = (ROOT / "deploy/vm1-monitoring/prometheus/rules/resources.yml").read_text(encoding="utf-8")
        block = rules[rules.index("alert: ContainerHighMemory"):]
        self.assertRegex(block[:block.index("for:")], r"\)\s*> 70\n")


if __name__ == "__main__":
    unittest.main()
