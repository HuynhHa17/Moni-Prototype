import importlib.util
import json
import sys
from pathlib import Path
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[3]
spec = importlib.util.spec_from_file_location("gpu_sim", ROOT / "src/agents/gpu_sim.py")
gpu_sim = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = gpu_sim
spec.loader.exec_module(gpu_sim)

NOON_UTC7 = 1765429200  # 2025-12-11 12:00 at UTC+7 (day: jobs likely)


def run(sim, seconds):
    for _ in range(int(seconds)):
        sim.step(1.0)


def metric(text, name):
    for line in text.splitlines():
        if line.startswith(name + "{"):
            return float(line.rsplit(" ", 1)[1])
    return None


class GpuModelTests(unittest.TestCase):
    def test_same_seed_same_series(self):
        a, b = (gpu_sim.GpuSim(seed=7, start_epoch=NOON_UTC7) for _ in range(2))
        seq = []
        for sim in (a, b):
            vals = []
            for _ in range(600):
                sim.step(1.0)
                vals.append((round(sim.gpu.util, 6), round(sim.gpu.temp, 6)))
            seq.append(vals)
        self.assertEqual(seq[0], seq[1])

    def test_idle_below_10_and_job_above_60(self):
        sim = gpu_sim.GpuSim(seed=3, start_epoch=NOON_UTC7)
        idle, job = [], []
        for _ in range(6 * 3600):
            sim.step(1.0)
            (job if sim.in_job else idle).append(sim.gpu.util)
        self.assertTrue(idle and job, "6 h of simulation must contain both phases")
        self.assertLess(max(idle), 10)
        self.assertGreater(min(job), 60)

    def test_temperature_lags_the_load(self):
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        sim.in_job, sim.job_util, sim.phase_left = True, 90.0, 3600
        sim.gpu.temp = 33.0
        run(sim, 10)
        self.assertLess(sim.gpu.temp, 40, "no step jump: temperature rises over minutes")
        run(sim, 600)
        self.assertGreater(sim.gpu.temp, 70)

    def test_fan_fault_overheats_within_5_minutes_and_throttles(self):
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        sim.in_job, sim.job_util, sim.phase_left = True, 85.0, 7200
        run(sim, 900)
        sim.fault("fan", "start")
        run(sim, 300)
        self.assertGreater(sim.gpu.temp, 85)
        self.assertEqual(metric(sim.render(), "DCGM_FI_DEV_SM_CLOCK"), 1000)

    def test_l9_fan_fault_overheats_an_idle_gpu_within_5_minutes(self):
        """L9: lab 11/12 17:34, fan fault at util 5% stayed at 65 degC and no card came."""
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        sim.in_job, sim.job_util, sim.phase_left = False, 2.0, 7200
        run(sim, 900)
        self.assertLess(sim.gpu.util, 10)
        sim.fault("fan", "start")
        run(sim, 300)
        self.assertGreater(sim.gpu.temp, 85)

    def test_ecc_fault_counts_and_never_decreases(self):
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        sim.fault("ecc", "start")
        text = sim.render()
        self.assertEqual(metric(text, "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"), 1)
        self.assertEqual(metric(text, "DCGM_FI_DEV_XID_ERRORS"), 48)
        self.assertIn('moni_gpu_sim_fault_active{gpu="0",type="ecc"} 1', text)
        sim.fault("clear", "stop")
        text = sim.render()
        self.assertEqual(metric(text, "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"), 1)
        self.assertEqual(metric(text, "DCGM_FI_DEV_XID_ERRORS"), 0)

    def test_lost_fault_shows_xid_79_then_series_disappear(self):
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        sim.fault("lost", "start")
        self.assertEqual(metric(sim.render(), "DCGM_FI_DEV_XID_ERRORS"), 79)
        run(sim, 61)
        text = sim.render()
        self.assertNotIn("DCGM_FI_DEV_GPU_TEMP{", text)
        self.assertIn('moni_gpu_sim_fault_active{gpu="0",type="lost"} 1', text)
        sim.fault("lost", "stop")
        self.assertIsNotNone(metric(sim.render(), "DCGM_FI_DEV_GPU_TEMP"))


class FaultEndpointTests(unittest.TestCase):
    def serve(self, token):
        sim = gpu_sim.GpuSim(seed=1, start_epoch=NOON_UTC7)
        server = ThreadingHTTPServer(("127.0.0.1", 0), gpu_sim.make_handler(sim, token))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        return sim, f"http://127.0.0.1:{server.server_address[1]}"

    def post(self, base, headers):
        req = urllib.request.Request(base + "/fault", method="POST", headers=headers,
                                     data=json.dumps({"gpu": "0", "type": "fan", "action": "start"}).encode())
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status
        except urllib.error.HTTPError as exc:
            return exc.code

    def test_missing_or_wrong_token_is_403(self):
        sim, base = self.serve("s3cret")
        self.assertEqual(self.post(base, {}), 403)
        self.assertEqual(self.post(base, {"Authorization": "Bearer nope"}), 403)
        self.assertEqual(sim.gpu.faults, set())
        self.assertEqual(self.post(base, {"Authorization": "Bearer s3cret"}), 200)
        self.assertEqual(sim.gpu.faults, {"fan"})

    def test_empty_server_token_is_fail_closed(self):
        _, base = self.serve("")
        self.assertEqual(self.post(base, {"Authorization": "Bearer "}), 403)

    def test_metrics_endpoint_serves_dcgm_names(self):
        _, base = self.serve("x")
        with urllib.request.urlopen(base + "/metrics", timeout=5) as resp:
            text = resp.read().decode()
        for name in ("DCGM_FI_DEV_GPU_UTIL", "DCGM_FI_DEV_GPU_TEMP", "DCGM_FI_DEV_POWER_USAGE",
                     "DCGM_FI_DEV_SM_CLOCK", "DCGM_FI_DEV_FB_USED", "DCGM_FI_DEV_FB_FREE",
                     "DCGM_FI_DEV_XID_ERRORS", "DCGM_FI_DEV_ECC_SBE_VOL_TOTAL", "DCGM_FI_DEV_ECC_DBE_VOL_TOTAL"):
            self.assertIn(name + '{gpu="0"', text)


if __name__ == "__main__":
    unittest.main()
