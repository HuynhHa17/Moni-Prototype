"""Small multi-target Redfish exporter for Moni (DC-01).

GET /redfish?target=<host:port>  ->  Prometheus metrics for that BMC / PDU.
Prometheus passes the target the same way as for blackbox and snmp_exporter.

The exporter walks the service root and reads only what the DC rules use:
    RackPDUs   -> redfish_pdu_power_on, redfish_pdu_input_voltage_volts, redfish_pdu_health
    Systems    -> redfish_system_power_on, redfish_system_health,
                  EthernetInterfaces -> redfish_nic_link_up,
                  Processors (ProcessorType GPU) -> redfish_gpu_temperature_celsius,
                  redfish_gpu_power_watts, redfish_gpu_ecc_uncorrectable_total, redfish_gpu_health
    Chassis/*/Power PowerSupplies -> redfish_psu_input_ok, redfish_psu_health
Health: 0 OK, 1 Warning, 2 Critical (3 = missing / unknown).

When the device does not answer, the response is HTTP 503, so Prometheus
records up{job="redfish"} == 0 for it (lost measurement, not an outage).
Standard library only; plain HTTP (TLS and auth are out of scope for the lab).
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

LISTEN_PORT = int(os.environ.get("REDFISH_EXPORTER_PORT", "9610"))
TIMEOUT = float(os.environ.get("REDFISH_TIMEOUT_SECONDS", "5"))
TARGET_RE = re.compile(r"^[A-Za-z0-9.\-\[\]:]+:\d{1,5}$")
HEALTH = {"OK": 0, "Warning": 1, "Critical": 2}


class TargetError(Exception):
    pass


def fetch(base: str, path: str) -> dict:
    try:
        with urllib.request.urlopen(f"{base}{path}", timeout=TIMEOUT) as resp:
            return json.load(resp)
    except (urllib.error.URLError, OSError, ValueError) as exc:
        raise TargetError(f"{path}: {exc}") from exc


def members(base: str, collection: dict | None) -> list[dict]:
    if not collection or "@odata.id" not in collection:
        return []
    coll = fetch(base, collection["@odata.id"])
    return [fetch(base, m["@odata.id"]) for m in coll.get("Members", []) if "@odata.id" in m]


def esc(value: str) -> str:
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def health(resource: dict) -> int:
    return HEALTH.get((resource.get("Status") or {}).get("Health"), 3)


def collect(target: str) -> list[tuple[str, dict, float]]:
    """Return (metric, labels, value) samples; raises TargetError if unreachable."""
    base = f"http://{target}"
    root = fetch(base, "/redfish/v1")
    samples: list[tuple[str, dict, float]] = []

    if "PowerEquipment" in root:
        equipment = fetch(base, root["PowerEquipment"]["@odata.id"])
        for pdu in members(base, equipment.get("RackPDUs")):
            labels = {"pdu": pdu.get("Id", "")}
            samples.append(("redfish_pdu_power_on", labels, 1.0 if pdu.get("PowerState") == "On" else 0.0))
            samples.append(("redfish_pdu_health", labels, health(pdu)))
            for feed in members(base, pdu.get("Mains")):
                volts = (feed.get("Voltage") or {}).get("Reading")
                if isinstance(volts, (int, float)):
                    samples.append(("redfish_pdu_input_voltage_volts",
                                    {**labels, "feed": feed.get("Id", "")}, float(volts)))

    for system in members(base, root.get("Systems")):
        labels = {"system": system.get("Id", "")}
        samples.append(("redfish_system_power_on", labels, 1.0 if system.get("PowerState") == "On" else 0.0))
        samples.append(("redfish_system_health", labels, health(system)))
        for nic in members(base, system.get("EthernetInterfaces")):
            samples.append(("redfish_nic_link_up", {**labels, "nic": nic.get("Id", "")},
                            1.0 if nic.get("LinkStatus") == "LinkUp" else 0.0))
        for proc in members(base, system.get("Processors")):
            if proc.get("ProcessorType") != "GPU":
                continue
            glabels = {**labels, "gpu": proc.get("Id", "")}
            samples.append(("redfish_gpu_health", glabels, health(proc)))
            metrics_link = proc.get("Metrics")
            if not metrics_link:
                continue
            pm = fetch(base, metrics_link["@odata.id"])
            for key, name in (("TemperatureCelsius", "redfish_gpu_temperature_celsius"),
                              ("ConsumedPowerWatt", "redfish_gpu_power_watts")):
                if isinstance(pm.get(key), (int, float)):
                    samples.append((name, glabels, float(pm[key])))
            ecc = ((pm.get("CacheMetricsTotal") or {}).get("LifeTime") or {}).get("UncorrectableECCErrorCount")
            if isinstance(ecc, (int, float)):
                samples.append(("redfish_gpu_ecc_uncorrectable_total", glabels, float(ecc)))

    for chassis in members(base, root.get("Chassis")):
        power_link = chassis.get("Power")
        if not power_link:
            continue
        power = fetch(base, power_link["@odata.id"])
        for psu in power.get("PowerSupplies", []):
            labels = {"chassis": chassis.get("Id", ""), "psu": psu.get("Name") or psu.get("MemberId", "")}
            state = (psu.get("Status") or {}).get("State")
            samples.append(("redfish_psu_input_ok", labels, 1.0 if state == "Enabled" and health(psu) == 0 else 0.0))
            samples.append(("redfish_psu_health", labels, health(psu)))
    return samples


HELP = {
    "redfish_up": "1 if the Redfish service answered",
    "redfish_scrape_duration_seconds": "time spent reading the Redfish service",
    "redfish_pdu_power_on": "1 if the rack PDU reports PowerState On",
    "redfish_pdu_health": "PDU health: 0 OK, 1 Warning, 2 Critical, 3 unknown",
    "redfish_pdu_input_voltage_volts": "voltage on the PDU input feed",
    "redfish_system_power_on": "1 if the computer system reports PowerState On",
    "redfish_system_health": "system health: 0 OK, 1 Warning, 2 Critical, 3 unknown",
    "redfish_nic_link_up": "1 if the network interface reports LinkUp",
    "redfish_gpu_health": "GPU health: 0 OK, 1 Warning, 2 Critical, 3 unknown",
    "redfish_gpu_temperature_celsius": "GPU temperature",
    "redfish_gpu_power_watts": "GPU power draw",
    "redfish_gpu_ecc_uncorrectable_total": "uncorrectable ECC errors over the GPU lifetime",
    "redfish_psu_input_ok": "1 if the power supply is enabled and healthy (has input power)",
    "redfish_psu_health": "power supply health: 0 OK, 1 Warning, 2 Critical, 3 unknown",
}


def render(samples: list[tuple[str, dict, float]]) -> str:
    lines, seen = [], set()
    for name, labels, value in samples:
        if name not in seen:
            seen.add(name)
            lines.append(f"# HELP {name} {HELP.get(name, name)}")
            lines.append(f"# TYPE {name} gauge")
        label_txt = ",".join(f'{k}="{esc(v)}"' for k, v in labels.items())
        lines.append(f"{name}{{{label_txt}}} {value:g}" if label_txt else f"{name} {value:g}")
    return "\n".join(lines) + "\n"


class Handler(BaseHTTPRequestHandler):
    server_version = "MoniRedfishExporter/1"

    def do_GET(self):  # noqa: N802 - http.server API
        url = urlparse(self.path)
        if url.path in ("/", "/health"):
            return self._send(200, "ok\n")
        if url.path != "/redfish":
            return self._send(404, "not found\n")
        target = (parse_qs(url.query).get("target") or [""])[0]
        if not TARGET_RE.match(target):
            return self._send(400, "target must be host:port\n")
        start = time.monotonic()
        try:
            samples = collect(target)
        except TargetError as exc:
            body = render([("redfish_up", {}, 0.0)]) + f"# error: {esc(str(exc))}\n"
            return self._send(503, body)
        samples = [("redfish_up", {}, 1.0),
                   ("redfish_scrape_duration_seconds", {}, time.monotonic() - start), *samples]
        return self._send(200, render(samples))

    def _send(self, code: int, body: str) -> None:
        data = body.encode()
        self.send_response(code)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        pass


def main() -> None:
    ThreadingHTTPServer(("0.0.0.0", LISTEN_PORT), Handler).serve_forever()


if __name__ == "__main__":
    main()
