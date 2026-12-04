from pathlib import Path
import subprocess
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "workload" / "scripts" / "container-memory-load.py"


class ContainerMemoryLoadTests(unittest.TestCase):
    def run_script(self, *args: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_rejects_target_above_safety_cap(self):
        result = self.run_script("--target-mib", "193", "--duration-seconds", "1")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--target-mib must be between 1 and 192", result.stderr)

    def test_rejects_duration_above_safety_cap(self):
        result = self.run_script("--target-mib", "1", "--duration-seconds", "601")
        self.assertEqual(result.returncode, 2)
        self.assertIn("--duration-seconds must be between 1 and 600", result.stderr)

    def test_rejects_total_ramp_and_hold_over_ten_minutes(self):
        result = self.run_script(
            "--target-mib", "192",
            "--duration-seconds", "25",
            "--step-mib", "1",
            "--step-interval-seconds", "30",
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("ramp plus hold duration must not exceed 600 seconds", result.stderr)


if __name__ == "__main__":
    unittest.main()
