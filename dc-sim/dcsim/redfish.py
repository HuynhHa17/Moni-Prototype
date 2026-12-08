"""Minimal DMTF Redfish service for the simulated PDUs and server (DC-01).

One process, one port per device (default):
    8001 -> pdu-a        /redfish/v1/PowerEquipment/RackPDUs/1
    8002 -> pdu-b        /redfish/v1/PowerEquipment/RackPDUs/1
    8003 -> dc01-srv01   /redfish/v1/Systems/1, /redfish/v1/Chassis/1/Power

Only the read-only resources the Moni exporter needs are served. The
management controllers are assumed to sit on standby power, so they keep
answering when their device loses input power; they report it instead.
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from dcsim import state as st

PORTS = {
    "pdu-a": int(os.environ.get("DCSIM_PORT_PDU_A", "8001")),
    "pdu-b": int(os.environ.get("DCSIM_PORT_PDU_B", "8002")),
    "dc01-srv01": int(os.environ.get("DCSIM_PORT_SRV01", "8003")),
}

ODATA = "/redfish/v1"


def _status(ok: bool, enabled: bool = True) -> dict:
    return {"State": "Enabled" if enabled else "StandbyOffline", "Health": "OK" if ok else "Critical"}


def pdu_resources(device: str, reading: dict) -> dict[str, dict]:
    on, input_ok = reading["switch_on"], reading["input_ok"]
    pdu = f"{ODATA}/PowerEquipment/RackPDUs/1"
    return {
        f"{ODATA}": {"@odata.id": ODATA, "Id": "RootService", "Name": f"{device} service root",
                     "RedfishVersion": "1.17.0",
                     "PowerEquipment": {"@odata.id": f"{ODATA}/PowerEquipment"}},
        f"{ODATA}/PowerEquipment": {"@odata.id": f"{ODATA}/PowerEquipment", "Id": "PowerEquipment",
                                    "RackPDUs": {"@odata.id": f"{ODATA}/PowerEquipment/RackPDUs"}},
        f"{ODATA}/PowerEquipment/RackPDUs": {"@odata.id": f"{ODATA}/PowerEquipment/RackPDUs",
                                             "Members": [{"@odata.id": pdu}], "Members@odata.count": 1},
        pdu: {"@odata.id": pdu, "Id": "1", "Name": device, "Model": "SIM-RPDU-16",
              "EquipmentType": "RackPDU", "PowerState": "On" if on else "Off",
              "Status": _status(input_ok, enabled=on),
              "Mains": {"@odata.id": f"{pdu}/Mains"}},
        f"{pdu}/Mains": {"@odata.id": f"{pdu}/Mains", "Members@odata.count": 1,
                         "Members": [{"@odata.id": f"{pdu}/Mains/AC1"}]},
        f"{pdu}/Mains/AC1": {"@odata.id": f"{pdu}/Mains/AC1", "Id": "AC1", "Name": "Input feed",
                             "Status": _status(input_ok),
                             "Voltage": {"Reading": 230.0 if input_ok else 0.0}},
    }


def server_resources(device: str, reading: dict) -> dict[str, dict]:
    system = f"{ODATA}/Systems/1"
    power = f"{ODATA}/Chassis/1/Power"
    psus = [{"MemberId": str(i), "Name": name,
             "Status": {"State": "Enabled" if ok else "UnavailableOffline", "Health": "OK" if ok else "Critical"},
             "LineInputVoltage": 230.0 if ok else 0.0}
            for i, (name, ok) in enumerate(reading["psu_ok"].items())]
    all_ok = all(reading["psu_ok"].values())
    return {
        f"{ODATA}": {"@odata.id": ODATA, "Id": "RootService", "Name": f"{device} BMC",
                     "RedfishVersion": "1.17.0",
                     "Systems": {"@odata.id": f"{ODATA}/Systems"},
                     "Chassis": {"@odata.id": f"{ODATA}/Chassis"}},
        f"{ODATA}/Systems": {"@odata.id": f"{ODATA}/Systems", "Members": [{"@odata.id": system}],
                             "Members@odata.count": 1},
        system: {"@odata.id": system, "Id": "1", "Name": device, "HostName": device,
                 "PowerState": "On" if reading["power_on"] else "Off",
                 "Status": _status(reading["power_on"] and all_ok)},
        f"{ODATA}/Chassis": {"@odata.id": f"{ODATA}/Chassis", "Members": [{"@odata.id": f"{ODATA}/Chassis/1"}],
                             "Members@odata.count": 1},
        f"{ODATA}/Chassis/1": {"@odata.id": f"{ODATA}/Chassis/1", "Id": "1", "Name": f"{device} chassis",
                               "Power": {"@odata.id": power}},
        power: {"@odata.id": power, "Id": "Power", "PowerSupplies": psus},
    }


def resources(device: str, now: float | None = None) -> dict[str, dict]:
    reading = st.snapshot(st.load(), now)[device]
    if device in st.PDU_FEEDS:
        return pdu_resources(device, reading)
    return server_resources(device, reading)


def handler_for(device: str):
    class Handler(BaseHTTPRequestHandler):
        server_version = "MoniDcSim/1"

        def do_GET(self):  # noqa: N802 - http.server API
            path = self.path.split("?", 1)[0].rstrip("/") or "/"
            if path == "/health":
                return self._send(200, {"status": "ok", "device": device})
            try:
                body = resources(device).get(path)
            except Exception as exc:  # broken state file -> look like a failing BMC
                return self._send(500, {"error": {"message": str(exc)}})
            if body is None:
                return self._send(404, {"error": {"code": "Base.1.0.ResourceMissingAtURI"}})
            return self._send(200, body)

        def _send(self, code: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, fmt, *args):  # keep container logs quiet
            pass

    return Handler


def main() -> None:
    servers = []
    for device, port in PORTS.items():
        srv = ThreadingHTTPServer(("0.0.0.0", port), handler_for(device))
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        servers.append(srv)
        print(f"dcsim.redfish: {device} on :{port}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        sys.exit(0)


if __name__ == "__main__":
    main()
