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


class L19ScenarioTests(unittest.TestCase):
    """L19: RAM, container OOM and network loss had rules or graphs but no scenario."""

    def test_new_scenarios_are_listed_in_usage(self):
        out = dry_run("--help")
        for name in ("mem-high", "container-oom", "net-loss"):
            with self.subTest(scenario=name):
                self.assertIn(name, out)

    def test_mem_high_runs_the_hog_on_vm2_for_a_bounded_time(self):
        out = dry_run("mem-high", "start")
        line = next(l for l in out.splitlines() if "mem-hog.py" in l)
        self.assertIn("[SSH vm2]", line)
        self.assertRegex(line, r"-d \d+")
        self.assertIn("pkill -f '[m]em-hog.py'", dry_run("mem-high", "stop"))

    def test_container_oom_runs_inside_postgres_and_can_be_stopped(self):
        out = dry_run("container-oom", "start")
        line = next(l for l in out.splitlines() if "container-oom.sh" in l)
        self.assertIn("[SSH vm2]", line)
        self.assertIn("exec -T postgres", line)
        self.assertIn("pkill", dry_run("container-oom", "stop"))

    def test_container_oom_script_reads_the_cgroup_limit_and_holds_then_overflows(self):
        script = (ROOT / "deploy/vm2-workload/chaos/container-oom.sh").read_text(encoding="utf-8")
        self.assertIn("memory.max", script)          # cgroup v2
        self.assertIn("memory.limit_in_bytes", script)  # cgroup v1
        self.assertIn("sleep", script)               # phase 1 holds above the 70% rule
        self.assertGreaterEqual(script.count("dd if=/dev/zero"), 2)  # phase 2 asks past the limit

    def test_net_loss_reverts_by_itself_and_stop_removes_the_qdisc(self):
        out = dry_run("net-loss", "start")
        line = next(l for l in out.splitlines() if "netem" in l)
        self.assertIn("[SSH vm2]", line)
        self.assertRegex(line, r"netem loss \d+%")
        self.assertIn("qdisc del", line, "must undo itself even if nobody runs stop")
        self.assertIn("sleep", line)
        self.assertIn("qdisc del", dry_run("net-loss", "stop"))


class MemHogTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import importlib.util
        spec = importlib.util.spec_from_file_location("mem_hog", ROOT / "deploy/vm2-workload/chaos/mem-hog.py")
        cls.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.mod)

    def test_target_pushes_used_ram_past_90_percent_but_keeps_a_floor(self):
        total, avail = 2_000_000_000, 1_200_000_000
        grab = self.mod.target_bytes(total, avail)
        used_after = 1 - (avail - grab) / total
        self.assertGreater(used_after, 0.90)
        self.assertGreaterEqual(avail - grab, 0.05 * total)

    def test_nothing_to_grab_when_ram_is_already_short(self):
        self.assertEqual(self.mod.target_bytes(2_000_000_000, 80_000_000), 0)


class L20ChaosLogAndSwapTests(unittest.TestCase):
    """L20, lab 12/12 15:19: mem-high showed nothing. VM2 has 2 GB swap: pages held once and
    never touched again went to swap, MemAvailable rose back, and the output went to /dev/null."""

    @classmethod
    def setUpClass(cls):
        import importlib.util
        spec = importlib.util.spec_from_file_location("mem_hog", ROOT / "deploy/vm2-workload/chaos/mem-hog.py")
        cls.mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.mod)

    def test_hog_tops_up_when_swap_gives_ram_back(self):
        total = 2_000_000_000
        self.assertGreater(self.mod.top_up_bytes(total, available=400_000_000), 0)

    def test_hog_does_not_top_up_near_the_floor(self):
        total = 2_000_000_000
        self.assertEqual(self.mod.top_up_bytes(total, available=int(0.06 * total) + 10_000_000), 0)

    def test_hog_keeps_its_pages_hot(self):
        text = (ROOT / "deploy/vm2-workload/chaos/mem-hog.py").read_text(encoding="utf-8")
        self.assertIn("def touch(", text)

    def test_vm2_chaos_output_goes_to_journald_and_a_file(self):
        for scenario in ("mem-high", "container-oom", "net-loss"):
            line = next(l for l in dry_run(scenario, "start").splitlines() if "[SSH vm2]" in l)
            with self.subTest(scenario=scenario):
                self.assertIn("systemd-cat -t moni-chaos", line)
                self.assertIn("moni-chaos.log", line)


class PkillSelfMatchTests(unittest.TestCase):
    """L23, lab 12/12 23:17: the benchmark died on `host_high_cpu stop` (ssh exit 255).
    `pkill -f cpu-load.sh` ran inside `bash -c "pkill -f cpu-load.sh ..."`, whose own command
    line matches, so pkill killed the shell that ran it and ssh lost its session."""

    def test_every_pkill_f_pattern_cannot_match_its_own_command_line(self):
        text = (ROOT / "demo.sh").read_text(encoding="utf-8")
        patterns = re.findall(r"pkill -f (\\?['\"]?)([^ ;'\"\\]+[^;'\"\\]*?)\1(?= |;|$|\\)", text)
        self.assertTrue(patterns)
        for _, pattern in patterns:
            with self.subTest(pattern=pattern):
                self.assertTrue(pattern.startswith("["), f"pkill -f {pattern} matches its own shell")

    def test_cpu_high_stop_kills_the_load_and_keeps_its_shell(self):
        stop = next(l for l in dry_run("cpu-high", "stop").splitlines() if "pkill" in l)
        command = stop.split("] ", 1)[1]
        victim = subprocess.Popen(["bash", "-c", "exec -a 'bash deploy/vm2-workload/chaos/cpu-load.sh -d 360' sleep 30"])
        try:
            out = subprocess.run(["bash", "-c", command + "; echo SURVIVED"], capture_output=True, text=True, timeout=10)
            self.assertIn("SURVIVED", out.stdout, "the stop command killed its own shell")
            self.assertEqual(out.returncode, 0)
            self.assertIsNotNone(victim.wait(timeout=5), "the load process must be stopped")
        finally:
            victim.kill()


if __name__ == "__main__":
    unittest.main()


class VpnStopRetriesTests(unittest.TestCase):
    """L29: SSH to EC2 goes over the Tailscale tunnel that vpn-cut just cut, so the first
    `vpn-cut stop` (benchmark: ~90 s after start, guard re-ups at 180 s) got exit 255."""

    def run_stop(self, fail_times: int, tries: str = "4"):
        import tempfile, os
        bash = shutil.which("bash")
        if bash is None:
            raise unittest.SkipTest("needs bash")
        with tempfile.TemporaryDirectory() as tmp:
            calls = Path(tmp) / "calls"
            fake = Path(tmp) / "ssh"
            fake.write_text(
                "#!/bin/bash\n"
                f'n=$(cat "{calls}" 2>/dev/null | wc -l); echo x >> "{calls}"\n'
                f'[ "$n" -lt {fail_times} ] && exit 255\nexit 0\n', encoding="utf-8")
            fake.chmod(0o755)
            env = {"PATH": f"{tmp}:/usr/bin:/bin", "MONI_SKIP_TEST_WINDOW": "1",
                   "VPN_STOP_RETRY_SLEEP": "0", "VPN_STOP_TRIES": tries}
            proc = subprocess.run([bash, DEMO.as_posix(), "--vm2-ssh", "vm2", "--ec2-ssh", "ec2",
                                   "vpn-cut", "stop"], cwd=ROOT, env=env, capture_output=True, text=True,
                                  encoding="utf-8", timeout=60)
            return proc, len(calls.read_text().splitlines()) if calls.exists() else 0

    def test_stop_waits_until_ssh_to_ec2_works_again(self):
        proc, n = self.run_stop(fail_times=2)
        self.assertEqual(proc.returncode, 0, proc.stderr[-400:])
        self.assertEqual(n, 3)

    def test_stop_still_fails_loudly_when_ec2_never_comes_back(self):
        proc, n = self.run_stop(fail_times=99, tries="3")
        self.assertNotEqual(proc.returncode, 0)
        self.assertEqual(n, 3)
        self.assertIn("EC2", proc.stderr)

    def test_default_retry_window_outlasts_the_guard(self):
        text = DEMO.read_text(encoding="utf-8")
        tries = int(re.search(r'VPN_STOP_TRIES:-(\d+)', text).group(1))
        pause = int(re.search(r'VPN_STOP_RETRY_SLEEP:-(\d+)', text).group(1))
        hold = int(re.search(r'VPN_CUT_SECONDS:-(\d+)', text).group(1))
        self.assertGreater(tries * pause, hold + 60)


class L30ScenarioTimingTests(unittest.TestCase):
    """L30: 25% loss needs ~2-3 min of flips plus for: 2m, and the
    "mem-high then db down" pair waits for HostHighMemory (for: 3m) before db goes down."""

    def test_net_loss_lasts_seven_minutes_by_default(self):
        self.assertIn('hold_s="${NET_LOSS_SECONDS:-420}"', DEMO.read_text(encoding="utf-8"))

    def test_mem_hog_holds_eight_minutes(self):
        self.assertIn("mem-hog.py -d 480", DEMO.read_text(encoding="utf-8"))


class L64RemoteTargetTests(unittest.TestCase):
    """L64, lab 18/12 21:10: `VPN_CUT_SECONDS=60 ./demo.sh vpn-cut start` on VM1 without
    EC2_SSH ran `sudo tailscale down` on VM1 itself (it failed for want of a password, so
    nothing was cut and nothing was reported). On VM1 a VM2/EC2 scenario must refuse to run
    locally; on VM2/EC2 themselves the local run stays."""

    def run_demo(self, *args, on_vm1: bool):
        bash = shutil.which("bash")
        if bash is None:
            raise unittest.SkipTest("needs bash")
        import tempfile, os
        with tempfile.TemporaryDirectory() as tmp:
            fake = Path(tmp) / "docker"
            fake.write_text("#!/bin/sh\n" + ("echo 0123456789ab\n" if on_vm1 else "") + "exit 0\n", encoding="utf-8")
            fake.chmod(0o755)
            env = {"PATH": f"{tmp}:/usr/bin:/bin"}
            proc = subprocess.run([bash, DEMO.as_posix(), "--dry-run", *args], cwd=ROOT, env=env,
                                  capture_output=True, text=True, encoding="utf-8")
        return proc.returncode, proc.stdout + proc.stderr

    def test_ec2_scenario_on_vm1_without_ec2_ssh_refuses(self):
        code, out = self.run_demo("vpn-cut", "start", on_vm1=True)
        self.assertEqual(code, 2, out)
        self.assertIn("EC2_SSH", out)
        self.assertNotIn("tailscale down", out)

    def test_vm2_scenario_on_vm1_without_vm2_ssh_refuses(self):
        code, out = self.run_demo("net-loss", "start", on_vm1=True)
        self.assertEqual(code, 2, out)
        self.assertIn("VM2_SSH", out)
        self.assertNotIn("netem", out)

    def test_on_the_target_machine_itself_the_local_run_stays(self):
        code, out = self.run_demo("vpn-cut", "start", on_vm1=False)
        self.assertEqual(code, 0, out)
        self.assertIn("[DRY-RUN][LOCAL]", out)
        self.assertIn("tailscale down", out)

