"""L48: a fault started over SSH must return at once while it keeps running in the background.

Night 2 (14/12): `demo.sh net-loss start` returned after 420 s and `mem-high start` after
480 s, so the next step of a composite scenario (db-down) only started once the first fault
was already gone. Cause: in `a && b && nohup c >/dev/null 2>&1 &` the `&` puts the whole
and-list in the background, and that subshell keeps SSH's stdout open until c ends.
The remote scripts are taken from `demo.sh --dry-run` and run here with stand-in commands."""

import os
import re
import signal
import subprocess
import tempfile
import textwrap
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKGROUND = ("cpu-high", "cpu-anomaly", "mem-high", "container-oom", "net-loss", "disk-full-slow")


def remote_script(scenario: str) -> str:
    out = subprocess.run(["bash", str(ROOT / "demo.sh"), "--dry-run", "--vm2-ssh", "vm2", scenario, "start"],
                         capture_output=True, text=True, env=dict(os.environ, MONI_SKIP_TEST_WINDOW="1"))
    lines = [ln.split("] ", 1)[1] for ln in out.stdout.splitlines() if ln.startswith("[DRY-RUN][SSH vm2]")]
    if not lines:
        raise AssertionError(f"{scenario}: no remote command in dry-run output:\n{out.stdout}{out.stderr}")
    return lines[-1]


class BackgroundFaultTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        (self.home / "Moni-Prototype").mkdir()
        bindir = self.home / "bin"
        bindir.mkdir()
        fakes = {
            "sudo": 'if [ "$1" = docker ]; then exec /bin/sleep 20; fi; exec "$@"',
            "tc": "exit 0",
            "ip": "echo 'default via 10.0.0.1 dev eth9'",
            "python3": "exec /bin/sleep 20",
            "bash-cpu": "",
            "systemd-cat": "cat >/dev/null",
            "sleep": "exec /bin/sleep 20",
        }
        for name, body in fakes.items():
            (bindir / name).write_text(f"#!/bin/bash\n{body}\n")
            (bindir / name).chmod(0o755)
        self.env = dict(os.environ, HOME=str(self.home), PATH=f"{bindir}:{os.environ['PATH']}")

    def run_remote(self, script):
        # Make cpu-load.sh exist and run long, like the real one.
        chaos = self.home / "Moni-Prototype/deploy/vm2-workload/chaos"
        chaos.mkdir(parents=True, exist_ok=True)
        (chaos / "cpu-load.sh").write_text("/bin/sleep 20\n")
        proc = subprocess.Popen(["bash", "-c", script], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                stdin=subprocess.PIPE, env=self.env, start_new_session=True)
        self.addCleanup(lambda: os.killpg(proc.pid, signal.SIGKILL) if proc.poll() is None else None)
        t = time.monotonic()
        try:
            proc.communicate(timeout=8)   # what ssh does: wait until the remote side closes stdout/stderr
        except subprocess.TimeoutExpired:
            return None
        finally:
            try:
                os.killpg(proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        return time.monotonic() - t

    def test_every_background_fault_returns_at_once(self):
        for scenario in BACKGROUND:
            with self.subTest(scenario=scenario):
                took = self.run_remote(remote_script(scenario))
                self.assertIsNotNone(took, f"{scenario} start held the SSH channel open")
                self.assertLess(took, 5)

    def test_no_nohup_is_backgrounded_together_with_an_and_list(self):
        for n, line in enumerate((ROOT / "demo.sh").read_text().splitlines(), 1):
            if "nohup" in line and ("run_vm2" in line or "run_ec2" in line):
                with self.subTest(line=n):
                    self.assertNotRegex(line, r"&&\s*nohup", "wrap it: a && { nohup c >/dev/null 2>&1 </dev/null & }")
                    self.assertIn("</dev/null", line)


if __name__ == "__main__":
    unittest.main()
