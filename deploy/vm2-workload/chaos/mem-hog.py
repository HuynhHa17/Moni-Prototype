#!/usr/bin/env python3
"""L19 mem-high: hold host RAM so that used RAM passes the HostHighMemory threshold (90 %).

Runs as the lab user on VM2 (no sudo). Takes MemAvailable minus a floor of 6 % of MemTotal,
so the kernel keeps headroom and the OOM killer is not the goal here (that is container-oom).
Exits by itself after -d seconds; `pkill -f mem-hog.py` stops it early.
"""

import argparse
import time

FLOOR = 0.06  # share of MemTotal left available: used RAM ends near 94 %
CHUNK = 64 * 1024 * 1024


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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("-d", "--duration", type=int, default=300, help="seconds to hold (default 300)")
    args = parser.parse_args()
    total, available = meminfo()
    goal = target_bytes(total, available)
    held = []
    while sum(len(b) for b in held) < goal:
        block = bytearray(min(CHUNK, goal - sum(len(b) for b in held)))
        block[::4096] = b"\x01" * len(range(0, len(block), 4096))  # touch every page: resident
        held.append(block)
    print(f"mem-hog: holding {goal // 2**20} MiB of {total // 2**20} MiB for {args.duration}s", flush=True)
    time.sleep(args.duration)


if __name__ == "__main__":
    main()
