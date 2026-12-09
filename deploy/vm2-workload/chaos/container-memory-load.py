"""Generate a bounded, timed memory working set for the CTN-02 lab test."""

from __future__ import annotations

import argparse
import gc
import math
import os
from pathlib import Path
import signal
import time

MIB = 1024 * 1024
MAX_TARGET_MIB = 192
MAX_DURATION_SECONDS = 600
PAGE_SIZE = 4096
PID_FILE = Path(os.environ.get("MONI_MEMORY_PID_FILE", "/tmp/container-memory-load.pid"))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target-mib", type=int, default=180)
    parser.add_argument("--duration-seconds", type=int, default=240,
                        help="hold time after reaching the requested target")
    parser.add_argument("--step-mib", type=int, default=16)
    parser.add_argument("--step-interval-seconds", type=int, default=2)
    args = parser.parse_args()

    if not 1 <= args.target_mib <= MAX_TARGET_MIB:
        parser.error(f"--target-mib must be between 1 and {MAX_TARGET_MIB}")
    if not 1 <= args.duration_seconds <= MAX_DURATION_SECONDS:
        parser.error(f"--duration-seconds must be between 1 and {MAX_DURATION_SECONDS}")
    if not 1 <= args.step_mib <= 32:
        parser.error("--step-mib must be between 1 and 32")
    if not 1 <= args.step_interval_seconds <= 30:
        parser.error("--step-interval-seconds must be between 1 and 30")

    ramp_seconds = math.ceil(args.target_mib / args.step_mib) * args.step_interval_seconds
    if ramp_seconds + args.duration_seconds > MAX_DURATION_SECONDS:
        parser.error("ramp plus hold duration must not exceed 600 seconds")
    return args


def touch_pages(block: bytearray) -> None:
    for offset in range(0, len(block), PAGE_SIZE):
        block[offset] = 1


def _pid_alive(pid: int) -> bool:
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong()
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def _acquire_pid_file(pid_file: Path) -> None:
    if pid_file.exists():
        try:
            existing_pid = int(pid_file.read_text(encoding="ascii").strip())
        except (OSError, ValueError):
            existing_pid = -1
        if _pid_alive(existing_pid):
            raise RuntimeError(f"another memory test may be running (PID {existing_pid}, file: {pid_file})")
        pid_file.unlink(missing_ok=True)
    pid_file.write_text(f"{os.getpid()}\n", encoding="ascii")


def _raise_interrupt(_signum: int, _frame) -> None:
    raise KeyboardInterrupt


def main() -> int:
    args = parse_args()
    signal.signal(signal.SIGTERM, _raise_interrupt)
    _acquire_pid_file(PID_FILE)
    target_bytes = args.target_mib * MIB
    step_bytes = args.step_mib * MIB
    blocks: list[bytearray] = []
    allocated = 0

    try:
        while allocated < target_bytes:
            block_size = min(step_bytes, target_bytes - allocated)
            block = bytearray(block_size)
            touch_pages(block)
            blocks.append(block)
            allocated += block_size
            print(f"Allocated {allocated / MIB:.0f}/{args.target_mib} MiB", flush=True)
            if allocated < target_bytes:
                time.sleep(args.step_interval_seconds)

        print(f"Holding target for {args.duration_seconds} seconds", flush=True)
        deadline = time.monotonic() + args.duration_seconds
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(1, remaining))
    except KeyboardInterrupt:
        print("Interrupted; releasing test allocation", flush=True)
        return 130
    finally:
        blocks.clear()
        gc.collect()
        PID_FILE.unlink(missing_ok=True)

    print("Memory test complete; allocation released", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
