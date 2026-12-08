"""State model of the simulated Data Center power chain (DC-01).

Devices (ids match ``topology.nodes`` of inventory.example.yml):

    ups-a ──► pdu-a ──┐
                      ├──► dc01-srv01   (two PSUs, runs on either feed)
    ups-b ──► pdu-b ──┘

One JSON file holds the *commands* (what the operator switched), never the
measured values: readers derive every reading (battery runtime, PDU power,
PSU state) from the commands and the current time. The SNMP agent and the
Redfish server both read the same file, so they always agree.

Collection lag (spec v12: SNMP/Redfish 30–90 s) is simulated with *pending*
changes: a command takes effect physically at ``t0`` but becomes visible to
the agents only at ``t0 + delay``. A UPS that went on battery at ``t0`` and
shows up 60 s later therefore already reports 60 s on battery, exactly like a
slow management card.

Standard library only; shared by the container (readers) and ``simctl`` on
the VM2 host (writer).
"""

from __future__ import annotations

import copy
import json
import os
import tempfile
import time
from pathlib import Path

UPS_IDS = ("ups-a", "ups-b")
PDU_FEEDS = {"pdu-a": "ups-a", "pdu-b": "ups-b"}           # pdu -> upstream ups
SERVER_PSUS = {"dc01-srv01": (("PSU A", "pdu-a"), ("PSU B", "pdu-b"))}

DEFAULT_RUNTIME = 1800          # seconds a full battery lasts
LOW_BATTERY_SECONDS = 300       # upsBatteryStatus = batteryLow below this

# UPS-MIB (RFC 1628) enumerations
OUTPUT_NONE, OUTPUT_NORMAL, OUTPUT_BATTERY = 2, 3, 5
BATTERY_UNKNOWN, BATTERY_NORMAL, BATTERY_LOW, BATTERY_DEPLETED = 1, 2, 3, 4

DEFAULT_PATH = Path(os.environ.get(
    "DCSIM_STATE", Path(__file__).resolve().parents[1] / "state" / "state.json"))


def default_devices() -> dict:
    devices: dict = {}
    for ups in UPS_IDS:
        devices[ups] = {"mode": "online", "battery_since": None,
                        "runtime_at_start": None, "runtime_full": DEFAULT_RUNTIME}
    for pdu in PDU_FEEDS:
        devices[pdu] = {"switch": "on"}
    for server in SERVER_PSUS:
        devices[server] = {"power": "on"}
    return devices


def default_state() -> dict:
    return {"version": 1, "delay": 0, "devices": default_devices(), "pending": []}


# -- persistence -------------------------------------------------------------------

def load(path: Path = DEFAULT_PATH) -> dict:
    try:
        with open(path, encoding="utf-8") as fh:
            state = json.load(fh)
    except FileNotFoundError:
        return default_state()
    base = default_state()
    base.update({k: v for k, v in state.items() if k in base})
    for dev, fields in default_devices().items():
        base["devices"].setdefault(dev, fields)
    return base


def save(state: dict, path: Path = DEFAULT_PATH) -> None:
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".state.", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(state, fh, indent=2, sort_keys=True)
        os.chmod(tmp, 0o644)
        os.replace(tmp, path)       # readers never see a half-written file
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)


# -- commands (writer side) ----------------------------------------------------------

def schedule(state: dict, changes: dict[str, dict], now: float | None = None,
             delay: float | None = None) -> float:
    """Queue ``changes`` (device -> fields) to become visible after ``delay`` seconds.

    Returns the time the change becomes visible. Due entries are folded into
    ``devices`` first so the pending list stays short.
    """
    now = time.time() if now is None else now
    delay = float(state.get("delay", 0) if delay is None else delay)
    compact(state, now)
    for dev in changes:
        if dev not in state["devices"]:
            raise KeyError(f"unknown device {dev!r}")
    visible_at = now + max(0.0, delay)
    state["pending"].append({"at": visible_at, "changes": copy.deepcopy(changes)})
    return visible_at


def compact(state: dict, now: float) -> None:
    keep = []
    for entry in sorted(state["pending"], key=lambda e: e["at"]):
        if entry["at"] <= now:
            for dev, fields in entry["changes"].items():
                state["devices"][dev].update(fields)
        else:
            keep.append(entry)
    state["pending"] = keep


def cmd_normal(now: float) -> dict:
    devices = default_devices()
    return devices


def cmd_ups_down(ups: str) -> dict:
    return {ups: {"mode": "off", "battery_since": None, "runtime_at_start": None}}


def cmd_ups_online(ups: str) -> dict:
    return {ups: {"mode": "online", "battery_since": None, "runtime_at_start": None}}


def cmd_on_battery(ups: str, now: float, runtime: float | None = None,
                   runtime_full: float = DEFAULT_RUNTIME) -> dict:
    runtime = runtime_full if runtime is None else runtime
    return {ups: {"mode": "battery", "battery_since": now,
                  "runtime_at_start": float(runtime), "runtime_full": float(runtime_full)}}


def cmd_pdu(pdu: str, on: bool) -> dict:
    return {pdu: {"switch": "on" if on else "off"}}


# -- readings (reader side) ----------------------------------------------------------

def effective_devices(state: dict, now: float) -> dict:
    """Device commands as the agents see them at ``now`` (pending applied if due)."""
    devices = copy.deepcopy(state["devices"])
    for entry in sorted(state.get("pending", []), key=lambda e: e["at"]):
        if entry["at"] <= now:
            for dev, fields in entry["changes"].items():
                devices.setdefault(dev, {}).update(fields)
    return devices


def ups_reading(dev: dict, now: float) -> dict:
    full = float(dev.get("runtime_full") or DEFAULT_RUNTIME)
    mode = dev.get("mode", "online")
    if mode == "online":
        return {"output_source": OUTPUT_NORMAL, "battery_status": BATTERY_NORMAL,
                "seconds_on_battery": 0, "runtime_seconds": full,
                "minutes_remaining": int(full // 60), "charge_pct": 100, "has_output": True}
    if mode == "battery":
        elapsed = max(0.0, now - float(dev.get("battery_since") or now))
        remaining = max(0.0, float(dev.get("runtime_at_start") or full) - elapsed)
        if remaining <= 0:
            return {"output_source": OUTPUT_NONE, "battery_status": BATTERY_DEPLETED,
                    "seconds_on_battery": int(elapsed), "runtime_seconds": 0.0,
                    "minutes_remaining": 0, "charge_pct": 0, "has_output": False}
        status = BATTERY_LOW if remaining < LOW_BATTERY_SECONDS else BATTERY_NORMAL
        return {"output_source": OUTPUT_BATTERY, "battery_status": status,
                "seconds_on_battery": int(elapsed), "runtime_seconds": remaining,
                "minutes_remaining": int(remaining // 60),
                "charge_pct": max(0, min(100, round(100 * remaining / full))), "has_output": True}
    # "off": the UPS itself failed, nothing on its output
    return {"output_source": OUTPUT_NONE, "battery_status": BATTERY_UNKNOWN,
            "seconds_on_battery": 0, "runtime_seconds": 0.0,
            "minutes_remaining": 0, "charge_pct": 0, "has_output": False}


def snapshot(state: dict, now: float | None = None) -> dict:
    """Everything the agents report, derived from commands and time."""
    now = time.time() if now is None else now
    devices = effective_devices(state, now)
    out: dict = {}
    for ups in UPS_IDS:
        out[ups] = ups_reading(devices[ups], now)
    for pdu, ups in PDU_FEEDS.items():
        out[pdu] = {"switch_on": devices[pdu].get("switch") == "on",
                    "input_ok": out[ups]["has_output"],
                    "powered": devices[pdu].get("switch") == "on" and out[ups]["has_output"]}
    for server, psus in SERVER_PSUS.items():
        psu_ok = {name: out[pdu]["powered"] for name, pdu in psus}
        out[server] = {"psu_ok": psu_ok,
                       "power_on": devices[server].get("power") == "on" and any(psu_ok.values())}
    return out
