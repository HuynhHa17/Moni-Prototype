"""FIX-241 #1: CloudWatch datapoints arrive ~10 min late; with their own timestamps
Prometheus instant queries and rules (5 min lookback) never see them."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]
CONFIG = ROOT / "deploy/ec2-cloud/cloudwatch-exporter.yml"


class CloudwatchConfigTests(unittest.TestCase):
    def test_exporter_uses_scrape_time_as_timestamp(self):
        text = CONFIG.read_text(encoding="utf-8")
        self.assertRegex(text, re.compile(r"^set_timestamp:\s*false\s*$", re.M))


if __name__ == "__main__":
    unittest.main()
