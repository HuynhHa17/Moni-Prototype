"""CLEAN-1: the shop workload (catalog/order/payment, traffic generator, SLO and HTTP
anomaly rules, public-* nodes) and the older items-api/nginx stack are gone from the
whole tracked tree. No allow-list: test data, comments and docs use the current
topology names (workload-db, gpu-0, cloud-ingress, ...)."""
from pathlib import Path
import re
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]

# Built from pieces so this file does not match itself.
LEGACY = [
    "catalog" + "-api", "order" + "-api", "payment" + "-mock", "shop" + "-api", "shop" + "_app",
    "traffic" + "-gen", "traffic" + "_gen", "slo" + ":", "public" + "-catalog", "public" + "-order",
    "public" + "-payment", "HttpTraffic" + "Anomaly", "HttpLatency" + "Anomaly", "Service" + "Slo",
    "items" + "-api", "ngi" + "nx",
]
PATTERN = re.compile("|".join(re.escape(name) for name in LEGACY), re.IGNORECASE)


def tracked_files():
    out = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, check=True, capture_output=True).stdout
    for name in out.decode("utf-8").split("\0"):
        path = ROOT / name
        if name and path.is_file():
            yield name, path


class NoLegacyNamesTests(unittest.TestCase):
    def test_no_file_mentions_the_shop_or_older_stacks(self):
        hits = []
        for name, path in tracked_files():
            try:
                text = path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            for lineno, line in enumerate(text.splitlines(), 1):
                match = PATTERN.search(line)
                if match:
                    hits.append(f"{name}:{lineno}: {match.group(0)}")
        self.assertEqual(hits, [], f"{len(hits)} legacy name(s) left")

    def test_no_file_is_named_after_the_shop(self):
        names = [name for name, _ in tracked_files() if PATTERN.search(name)]
        self.assertEqual(names, [])


if __name__ == "__main__":
    unittest.main()
