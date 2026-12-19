#!/usr/bin/env python3
"""L19 mem-high: hold host RAM so that used RAM passes the HostHighMemory threshold (90 %).

Runs as the lab user on VM2 (no sudo). Takes MemAvailable minus a floor of 6 % of MemTotal,
so the kernel keeps headroom and the OOM killer is not the goal here (that is container-oom).

L20: VM2 has swap. Pages held once and never touched again are swapped out, MemAvailable rises
back and the alert never holds for its 3 minutes. So every few seconds the hog touches all its
pages (keeps them hot) and grabs more if MemAvailable has risen above the floor again.

Exits by itself after -d seconds; `pkill -f mem-hog.py` stops it early.
"""

import argparse
import time

FLOOR = 0.06   # share of MemTotal left available: used RAM ends near 94 %
SLACK = 0.02   # top up only when available is this far above the floor
CHUNK = 64 * 1024 * 1024
PAGE = 4096
TICK = 5       # seconds between touch / top-up rounds


def meminfo(path="/proc/meminfo"):
    values = {}
    with open(path, encoding="ascii") as fh:
        for line in fh:
            key, rest = line.split(":", 1)
            values[key] = int(rest.split()[0]) * 1024
    return values["MemTotal"], values["MemAvailable"]


def target_bytes(total: int, available: int) -> int:
    """Bytes to hold so that only FLOOR of total stays available; 0 if already short."""
    return max(0, available - int(FLOOR * total))


def top_up_bytes(total: int, available: int) -> int:
    """More bytes to grab when swap has given RAM back; 0 while close to the floor."""
    if available <= int((FLOOR + SLACK) * total):
        return 0
    return target_bytes(total, available)


def grab(held: list, nbytes: int) -> None:
    while nbytes > 0:
        block = bytearray(min(CHUNK, nbytes))
        touch(block)
        held.append(block)
        nbytes -= len(block)


def touch(block: bytearray) -> None:
    """Write one byte per page: the page is resident and recently used, so not swapped first."""
    block[::PAGE] = b"\x01" * len(range(0, len(block), PAGE))


def mib(n: int) -> int:
    return n // 2**20


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-d", "--duration", type=int, default=300, help="seconds to hold (default 300)")
    parser.add_argument(
        "-r",
        "--ramp",
        type=int,
        default=0,
        help="seconds to ramp memory linearly up to target (0 = immediate grab; >0 = gradual mem-leak)",
    )
    args = parser.parse_args()
    total, available = meminfo()
    held: list = []
    t_start = time.monotonic()

    if args.ramp <= 0:
        grab(held, target_bytes(total, available))
        print(f"mem-hog: start, holding {mib(sum(map(len, held)))} MiB of {mib(total)} MiB for {args.duration}s", flush=True)
    else:
        full_goal = target_bytes(total, available)
        print(
            f"mem-hog: gradual leak start, ramping up to {mib(full_goal)} MiB over {args.ramp}s (total {args.duration}s)",
            flush=True,
        )

    end = t_start + args.duration
    while time.monotonic() < end:
        time.sleep(TICK)
        for block in held:
            touch(block)
        total, available = meminfo()
        elapsed = time.monotonic() - t_start
        if args.ramp > 0 and elapsed < args.ramp:
            frac = min(1.0, elapsed / float(args.ramp))
            cur_held = sum(map(len, held))
            full_needed = cur_held + target_bytes(total, available)
            desired_now = int(frac * full_needed)
            more = max(0, desired_now - cur_held)
        else:
            more = top_up_bytes(total, available)
        if more:
            grab(held, more)
        used = 100 * (1 - available / total)
        print(f"mem-hog: holding {mib(sum(map(len, held)))} MiB, host used {used:.0f}%"
              + (f", topped up {mib(more)} MiB" if more else ""), flush=True)
    print("mem-hog: done, releasing", flush=True)


if __name__ == "__main__":
    main()
