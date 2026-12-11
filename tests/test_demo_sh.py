"""demo.sh pitfalls seen on the lab (LAB-A L5, L6, L13)."""

from pathlib import Path
import re
import shutil
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[1]
DEMO = ROOT / "demo.sh"


def dry_run(*args, env_extra=None) -> str:
    bash = shutil.which("bash")
    if bash is None:
        raise unittest.SkipTest("needs bash")
    env = {"PATH": "/usr/bin:/bin", **(env_extra or {})}
    proc = subprocess.run([bash, DEMO.as_posix(), "--vm2-ssh", "vm2", "--ec2-ssh", "ec2", "--dry-run", *args],
                          cwd=ROOT, env=env, capture_output=True, text=True, encoding="utf-8")
    return proc.stdout + proc.stderr


class DemoShTests(unittest.TestCase):
    def test_l5_sudo_scripts_use_the_absolute_repo_path(self):
        """The narrow sudoers rule names absolute paths; a relative one asks for a password."""
        text = DEMO.read_text(encoding="utf-8")
        self.assertFalse("sudo bash deploy/" in text, "relative path under sudo")
        for call in re.findall(r"sudo bash (\S+)", text):
            with self.subTest(call=call):
                self.assertTrue(call.startswith(("~/Moni-Prototype/deploy/", "$D")), call)

    def test_l6_disk_full_start_tears_down_a_stale_unmounted_image_first(self):
        out = dry_run("disk-full", "start")
        line = next(l for l in out.splitlines() if "disktest.sh" in l and "setup" in l)
        self.assertIn("teardown", line)
        self.assertLess(line.index("teardown"), line.index("setup"))
        self.assertIn("mountpoint -q /mnt/moni-disktest", line, "only an image that is not mounted")

    def test_l13_engine_db_down_stop_waits_for_postgres_before_writing(self):
        out = dry_run("engine-db-down", "stop")
        lines = out.splitlines()
        start = next(i for i, l in enumerate(lines) if "start postgres" in l)
        ready = next(i for i, l in enumerate(lines) if "pg_isready" in l)
        write = next(i for i, l in enumerate(lines) if "test_windows" in l)
        self.assertLess(start, ready)
        self.assertLess(ready, write)


if __name__ == "__main__":
    unittest.main()
