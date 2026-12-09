"""snmpd pass_persist handler for one simulated SNMP device.

    ups-a / ups-b  UPS-MIB (RFC 1628)            .1.3.6.1.2.1.33
    sw-01          IF-MIB ifTable (RFC 2863)      .1.3.6.1.2.1.2
    rack-01-env    ENTITY-SENSOR-MIB (RFC 3433)   .1.3.6.1.2.1.99

snmpd.conf:  pass_persist <base> /usr/bin/python3 -m dcsim.snmp_pass <device>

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
IF_BASE = "1.3.6.1.2.1.2"
SENSOR_BASE = "1.3.6.1.2.1.99.1.1.1"
DEVICES = (*st.UPS_IDS, st.SWITCH_ID, st.ENV_ID)
BASE_OF = {**{u: BASE for u in st.UPS_IDS}, st.SWITCH_ID: IF_BASE, st.ENV_ID: "1.3.6.1.2.1.99"}


def oid_key(oid: str) -> tuple[int, ...]:
    return tuple(int(part) for part in oid.strip(".").split(".") if part)


def table(device: str, now: float | None = None) -> dict[str, tuple[str, str]]:
    """Every OID the device answers right now: oid -> (type, value)."""
    now = time.time() if now is None else now
    snap = st.snapshot(st.load(), now)
    if device == st.SWITCH_ID:
        return switch_table(snap[device])
    if device == st.ENV_ID:
        return sensor_table(snap[device])
    ups = device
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


def switch_table(r: dict) -> dict[str, tuple[str, str]]:
    """IF-MIB of sw-01. A switch without power answers nothing at all."""
    if not r["alive"]:
        return {}
    out = {f"{IF_BASE}.1.0": ("integer", str(len(r["ports"])))}                # ifNumber
    for index, port in r["ports"].items():
        out[f"{IF_BASE}.2.1.1.{index}"] = ("integer", str(index))              # ifIndex
        out[f"{IF_BASE}.2.1.2.{index}"] = ("string", port["descr"])            # ifDescr
        out[f"{IF_BASE}.2.1.7.{index}"] = ("integer", str(port["admin"]))      # ifAdminStatus
        out[f"{IF_BASE}.2.1.8.{index}"] = ("integer", str(port["oper"]))       # ifOperStatus
    return out


def sensor_table(r: dict) -> dict[str, tuple[str, str]]:
    """entPhySensorTable: index 1 temperature (celsius), 2 humidity (percentRH)."""
    out = {}
    for index, sensor_type, value in ((1, 8, r["temp"]), (2, 9, r["humidity"])):
        out[f"{SENSOR_BASE}.1.{index}"] = ("integer", str(sensor_type))        # entPhySensorType
        out[f"{SENSOR_BASE}.2.{index}"] = ("integer", "9")                     # scale: units
        out[f"{SENSOR_BASE}.3.{index}"] = ("integer", "0")                     # precision
        out[f"{SENSOR_BASE}.4.{index}"] = ("integer", str(int(round(value))))  # entPhySensorValue
        out[f"{SENSOR_BASE}.5.{index}"] = ("integer", "1")                     # operStatus ok
    return out


def answer(command: str, oid: str, device: str, now: float | None = None) -> list[str]:
    values = table(device, now)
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


def serve(device: str, stdin=sys.stdin, stdout=sys.stdout) -> None:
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
                out = answer(command, oid, device)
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
    if len(sys.argv) != 2 or sys.argv[1] not in DEVICES:
        sys.exit(f"usage: python -m dcsim.snmp_pass {{{'|'.join(DEVICES)}}}")
    serve(sys.argv[1])
