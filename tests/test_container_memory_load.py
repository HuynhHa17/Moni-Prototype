import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "deploy" / "vm2-workload" / "chaos" / "container-memory-load.py"


class ContainerMemoryLoadTests(unittest.TestCase):
    def run_script(self, *args: str, env: dict | None = None) -> subprocess.CompletedProcess:
        merged_env = os.environ.copy()
        if env:
            merged_env.update(env)
        return subprocess.run(
            [sys.executable, str(SCRIPT), *args],
            capture_output=True,
            text=True,
            check=False,
            env=merged_env,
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

    def test_recovers_from_stale_pid_file_and_cleans_up(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_file = Path(directory) / "memory.pid"
            pid_file.write_text("99999999\n", encoding="ascii")
            result = self.run_script(
                "--target-mib", "1",
                "--duration-seconds", "1",
                env={"MONI_MEMORY_PID_FILE": str(pid_file)},
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertFalse(pid_file.exists())

    def test_rejects_when_active_pid_owns_pid_file(self):
        with tempfile.TemporaryDirectory() as directory:
            pid_file = Path(directory) / "memory.pid"
            pid_file.write_text(f"{os.getpid()}\n", encoding="ascii")
            result = self.run_script(
                "--target-mib", "1",
                "--duration-seconds", "1",
                env={"MONI_MEMORY_PID_FILE": str(pid_file)},
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("another memory test may be running", result.stderr)
            self.assertTrue(pid_file.exists())


if __name__ == "__main__":
    unittest.main()
