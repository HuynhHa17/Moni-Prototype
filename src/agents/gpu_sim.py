"""Simulated GPU server for VM2 (Part B): one GPU, NVIDIA dcgm-exporter metric names.

Rules and dashboards written against this simulator run unchanged on a real GPU
server by replacing the container with nvidia/dcgm-exporter. Metric names follow
dcgm-exporter `etc/default-counters.csv` up to 4.8.x (4.9.0 renamed them with unit
suffixes, e.g. DCGM_FI_DEV_GPU_TEMP_CELSIUS). The two ECC counters are commented out
in the default CSV: a real deployment must enable them in its counters file.

Model (1 s steps, fixed seed so tests repeat):
- load: random jobs of 20-90 min at 70-98 % (+/-5 jitter), idle gaps of 5-40 min at 0-5 %;
  fewer jobs at night (TZ offset);
- temperature follows 32 + 0.5 * util with a 120 s time constant, +/-1 degC noise;
  with the fan fault the target is max(95, normal + 30) degC, idle or not (L9);
- power 60 + 3.4 * util W +/-5; SM clock 1410 MHz, 1000 MHz when temp >= 87 degC.

Faults: `POST /fault` with `Authorization: Bearer <GPU_FAULT_TOKEN>` (empty token on
the server -> 403, fail-closed), body `{"gpu": "0", "type": "fan|ecc|lost", "action":
"start|stop"}`. `type: clear` stops everything. ECC counters never go down.
`moni_gpu_sim_fault_active{gpu,type}` gives the benchmark an exact t0.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import hmac
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import math
import os
import random
import threading
import time

FAULT_TYPES = ("fan", "ecc", "lost")
TAU_S = 120.0
THROTTLE_C = 87.0
SM_CLOCK_MHZ, SM_THROTTLED_MHZ = 1410, 1000
FB_TOTAL_MIB = 40960
LOST_XID_S = 60.0  # XID 79 stays visible for 4 scrapes before the GPU falls off the bus
UUID = "GPU-5a1d0c4e-0000-4000-8000-000000000000"  # fixed, fake


@dataclass
class Gpu:
    index: str = "0"
    util: float = 0.0
    temp: float = 32.0
    fb_used: float = 500.0
    xid: int = 0
    ecc_sbe: int = 0
    ecc_dbe: int = 0
    faults: set = field(default_factory=set)
    lost_at: float | None = None  # sim time when the "lost" fault started


class GpuSim:
    def __init__(self, seed: int = 42, tz_offset_hours: float = 7.0, hostname: str = "workload-vm2",
                 start_epoch: float | None = None):
        self.rng = random.Random(seed)
        self.tz_offset_hours = tz_offset_hours
        self.hostname = hostname
        self.now = float(start_epoch if start_epoch is not None else time.time())
        self.gpu = Gpu()
        self.job_util = 0.0
        self.phase_left = 0.0
        self.in_job = False
        self.lock = threading.Lock()
        self._next_phase()

    # -- load schedule -----------------------------------------------------------------
    def _is_night(self) -> bool:
        hour = ((self.now / 3600.0) + self.tz_offset_hours) % 24
        return hour >= 22 or hour < 6

    def _next_phase(self) -> None:
        start_job = (not self.in_job) and self.rng.random() < (0.35 if self._is_night() else 0.85)
        if start_job:
            self.in_job = True
            self.phase_left = self.rng.uniform(20, 90) * 60
            self.job_util = self.rng.uniform(70, 98)
            self.gpu.fb_used = self.rng.uniform(18000, 36000)
        else:
            self.in_job = False
            self.phase_left = self.rng.uniform(5, 40) * 60
            self.job_util = self.rng.uniform(0, 5)
            self.gpu.fb_used = self.rng.uniform(300, 700)

    def step(self, dt: float = 1.0) -> None:
        with self.lock:
            g = self.gpu
            self.now += dt
            self.phase_left -= dt
            if self.phase_left <= 0:
                self._next_phase()
            jitter = self.rng.uniform(-5, 5) if self.in_job else self.rng.uniform(-1, 1)
            g.util = min(100.0, max(0.0, self.job_util + jitter))
            target = 32 + 0.5 * g.util
            if "fan" in g.faults:
                # L9 (basis S): a dead fan overheats the GPU at any load, idle included.
                target = max(95.0, target + 30)
            g.temp += (target - g.temp) * (1 - math.exp(-dt / TAU_S))

    # -- faults ------------------------------------------------------------------------
    def fault(self, kind: str, action: str) -> None:
        with self.lock:
            g = self.gpu
            if kind == "clear" or action == "stop":
                kinds = set(FAULT_TYPES) if kind == "clear" else {kind}
                g.faults -= kinds
                if "lost" in kinds:
                    g.lost_at = None
                g.xid = 0
                return
            if kind not in FAULT_TYPES or action != "start":
                raise ValueError(f"unknown fault {kind}/{action}")
            g.faults.add(kind)
            if kind == "ecc":
                g.ecc_dbe += 1
                g.xid = 48
            elif kind == "lost":
                g.lost_at = self.now
                g.xid = 79

    def gpu_visible(self) -> bool:
        g = self.gpu
        return g.lost_at is None or self.now - g.lost_at < LOST_XID_S

    # -- exposition --------------------------------------------------------------------
    def render(self) -> str:
        with self.lock:
            g = self.gpu
            out = [
                "# HELP moni_gpu_sim_fault_active 1 while a fault is injected into gpu-sim.",
                "# TYPE moni_gpu_sim_fault_active gauge",
            ]
            for kind in FAULT_TYPES:
                out.append(f'moni_gpu_sim_fault_active{{gpu="{g.index}",type="{kind}"}} {int(kind in g.faults)}')
            if not self.gpu_visible():
                return "\n".join(out) + "\n"
            labels = (f'gpu="{g.index}",UUID="{UUID}",device="nvidia{g.index}",'
                      f'modelName="Simulated A100",Hostname="{self.hostname}"')
            temp = g.temp + self.rng.uniform(-1, 1)
            power = 60 + 3.4 * g.util + self.rng.uniform(-5, 5)
            clock = SM_THROTTLED_MHZ if g.temp >= THROTTLE_C else SM_CLOCK_MHZ
            metrics = [
                ("DCGM_FI_DEV_GPU_UTIL", "gauge", "GPU utilization (in %).", round(g.util)),
                ("DCGM_FI_DEV_GPU_TEMP", "gauge", "GPU temperature (in C).", round(temp)),
                ("DCGM_FI_DEV_POWER_USAGE", "gauge", "Power draw (in W).", round(power, 3)),
                ("DCGM_FI_DEV_SM_CLOCK", "gauge", "SM clock frequency (in MHz).", clock),
                ("DCGM_FI_DEV_FB_USED", "gauge", "Framebuffer memory used (in MiB).", round(g.fb_used)),
                ("DCGM_FI_DEV_FB_FREE", "gauge", "Framebuffer memory free (in MiB).", round(FB_TOTAL_MIB - g.fb_used)),
                ("DCGM_FI_DEV_XID_ERRORS", "gauge", "Value of the last XID error encountered.", g.xid),
                ("DCGM_FI_DEV_ECC_SBE_VOL_TOTAL", "counter", "Total number of single-bit volatile ECC errors.", g.ecc_sbe),
                ("DCGM_FI_DEV_ECC_DBE_VOL_TOTAL", "counter", "Total number of double-bit volatile ECC errors.", g.ecc_dbe),
            ]
            for name, kind, help_text, value in metrics:
                out += [f"# HELP {name} {help_text}", f"# TYPE {name} {kind}", f"{name}{{{labels}}} {value}"]
            return "\n".join(out) + "\n"


def make_handler(sim: GpuSim, token: str):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):  # never log request lines (they could carry the token)
            pass

        def _send(self, code: int, body: str, ctype: str = "text/plain; charset=utf-8") -> None:
            data = body.encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self):
            if self.path == "/metrics":
                self._send(200, sim.render(), "text/plain; version=0.0.4")
            else:
                self._send(404, "not found\n")

        def do_POST(self):
            if self.path != "/fault":
                return self._send(404, "not found\n")
            supplied = self.headers.get("Authorization", "")
            if not token or not hmac.compare_digest(supplied, f"Bearer {token}"):
                return self._send(403, "forbidden\n")
            length = int(self.headers.get("Content-Length") or 0)
            if length > 4096:
                return self._send(413, "too large\n")
            try:
                body = json.loads(self.rfile.read(length) or b"{}")
                if str(body.get("gpu", "0")) != sim.gpu.index:
                    raise ValueError("unknown gpu")
                sim.fault(str(body.get("type", "")), str(body.get("action", "start")))
            except (ValueError, AttributeError) as exc:
                return self._send(400, f"bad request: {exc}\n")
            self._send(200, "ok\n")

    return Handler


def main() -> int:
    sim = GpuSim(seed=int(os.environ.get("GPU_SIM_SEED", "42")),
                 tz_offset_hours=float(os.environ.get("GPU_SIM_TZ_OFFSET_HOURS", "7.0")),
                 hostname=os.environ.get("GPU_SIM_HOSTNAME", "workload-vm2"))
    token = os.environ.get("GPU_FAULT_TOKEN", "").strip()
    if not token:
        print("gpu-sim: GPU_FAULT_TOKEN rỗng, POST /fault luôn trả 403", flush=True)

    def tick():
        while True:
            time.sleep(1.0)
            sim.step(1.0)

    threading.Thread(target=tick, daemon=True).start()
    port = int(os.environ.get("GPU_SIM_PORT", "9400"))
    print(f"gpu-sim: listening on :{port}", flush=True)
    ThreadingHTTPServer(("0.0.0.0", port), make_handler(sim, token)).serve_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
