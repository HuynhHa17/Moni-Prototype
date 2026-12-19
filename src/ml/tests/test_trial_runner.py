"""ML-07: the lab trial protocol as a script, so n >= 5 per scenario runs unattended overnight.

19/12: 4 of 7 trials were invalid (1.6 s long, three scenarios overlapping 09:37-09:44 UTC, or run
while model_ready = 0). The runner runs one scenario at a time, waits for model_ready = 1, stops
each scenario after its own duration and leaves a gap before the next.
"""

from pathlib import Path
import shutil
import subprocess
import unittest

ROOT = Path(__file__).resolve().parents[3]
SCRIPT = ROOT / "src/ml/eval/run_trials.sh"


class TrialRunnerTests(unittest.TestCase):
    def plan(self, **env):
        bash = shutil.which("bash")
        if bash is None:
            raise unittest.SkipTest("needs bash")
        proc = subprocess.run([bash, SCRIPT.as_posix(), "--plan"], cwd=ROOT, capture_output=True, text=True,
                              env={"PATH": "/usr/bin:/bin", **env}, encoding="utf-8")
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return [l.split() for l in proc.stdout.splitlines() if l and not l.startswith("#")]

    def test_plan_has_five_trials_of_each_scenario_one_at_a_time(self):
        rows = self.plan()
        names = [r[0] for r in rows]
        for sc in ("db-degrade", "mem-leak", "disk-full-slow"):
            self.assertEqual(names.count(sc), 5, sc)
        # interleaved, never the same scenario twice in a row
        self.assertTrue(all(a != b for a, b in zip(names, names[1:])))

    def test_db_degrade_covers_three_degrade_lengths(self):
        lengths = sorted({r[1] for r in self.plan() if r[0] == "db-degrade"})
        self.assertEqual(lengths, ["DB_DEGRADE_SECONDS=120", "DB_DEGRADE_SECONDS=210", "DB_DEGRADE_SECONDS=60"])

    def test_rounds_can_be_shortened(self):
        self.assertEqual(len(self.plan(ROUNDS="2")), 6)

    def test_script_waits_for_model_ready_stops_each_trial_and_leaves_a_gap(self):
        text = SCRIPT.read_text(encoding="utf-8")
        self.assertIn("moni_ml_model_ready", text)
        self.assertIn("demo.sh", text)
        self.assertIn(" stop", text)
        self.assertIn("GAP_S", text)
        self.assertIn("VM2_SSH", text)
        subprocess.run(["bash", "-n", SCRIPT.as_posix()], check=True)


if __name__ == "__main__":
    unittest.main()
