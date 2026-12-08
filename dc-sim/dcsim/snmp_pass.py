"""snmpd pass_persist handler: serves UPS-MIB (RFC 1628) for one simulated UPS.

snmpd.conf:  pass_persist .1.3.6.1.2.1.33 /usr/bin/python3 -m dcsim.snmp_pass ups-a

Protocol (net-snmp snmpd.conf(5), pass_persist): snmpd writes "PING" and
expects "PONG"; "get"/"getnext" followed by an OID line is answered with
three lines (OID, type, value) or "NONE"; "set" is refused (not-writable).
Values are read from the shared state file on every request, so a simctl
command is visible on the next poll.
"""

from __future__ import annotations

import sys
import time

from dcsim import state as st

BASE = "1.3.6.1.2.1.33"


def oid_key(oid: str) -> tuple[int, ...]:
    return tuple(int(part) for part in oid.strip(".").split(".") if part)


def table(ups: str, now: float | None = None) -> dict[str, tuple[str, str]]:
    """Scalars of the UPS-MIB groups the snmp_exporter module walks."""
    now = time.time() if now is None else now
    snap = st.snapshot(st.load(), now)
    r = snap[ups]
    return {
        f"{BASE}.1.1.1.0": ("string", "Moni DC-sim"),                       # upsIdentManufacturer
        f"{BASE}.1.1.2.0": ("string", "SIM-UPS-3000"),                      # upsIdentModel
        f"{BASE}.1.1.5.0": ("string", ups),                                 # upsIdentName
        f"{BASE}.1.2.1.0": ("integer", str(r["battery_status"])),           # upsBatteryStatus
        f"{BASE}.1.2.2.0": ("integer", str(r["seconds_on_battery"])),       # upsSecondsOnBattery
        f"{BASE}.1.2.3.0": ("integer", str(r["minutes_remaining"])),        # upsEstimatedMinutesRemaining
        f"{BASE}.1.2.4.0": ("integer", str(r["charge_pct"])),               # upsEstimatedChargeRemaining
        f"{BASE}.1.4.1.0": ("integer", str(r["output_source"])),            # upsOutputSource
    }


def answer(command: str, oid: str, ups: str, now: float | None = None) -> list[str]:
    values = table(ups, now)
    oid = oid.strip().lstrip(".")
    if command == "get":
        hit = values.get(oid)
        return [f".{oid}", *hit] if hit else ["NONE"]
    if command == "getnext":
        want = oid_key(oid)
        for candidate in sorted(values, key=oid_key):
            if oid_key(candidate) > want:
                return [f".{candidate}", *values[candidate]]
        return ["NONE"]
    return ["NONE"]


def serve(ups: str, stdin=sys.stdin, stdout=sys.stdout) -> None:
    while True:
        line = stdin.readline()
        if not line:
            return
        command = line.strip().lower()
        if command == "":
            return
        if command == "ping":
            out = ["PONG"]
        elif command in ("get", "getnext"):
            oid = stdin.readline()
            try:
                out = answer(command, oid, ups)
            except Exception as exc:  # a broken state file must not kill snmpd's helper
                print(f"dcsim.snmp_pass: {exc}", file=sys.stderr)
                out = ["NONE"]
        elif command == "set":
            stdin.readline()
            stdin.readline()
            out = ["not-writable"]
        else:
            out = ["NONE"]
        stdout.write("\n".join(out) + "\n")
        stdout.flush()


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in st.UPS_IDS:
        sys.exit(f"usage: python -m dcsim.snmp_pass {{{'|'.join(st.UPS_IDS)}}}")
    serve(sys.argv[1])
