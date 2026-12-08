"""Unit tests for dc-sim (DC-01): state model, simctl, SNMP pass_persist, Redfish."""

from __future__ import annotations

import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from dcsim import redfish, snmp_pass, state as st  # noqa: E402

UPS_BASE = ".1.3.6.1.2.1.33.1"


class StateFile(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "state.json"
        self._old = st.DEFAULT_PATH
        # snmp_pass / redfish read through st.load() with the default path
        st.DEFAULT_PATH = self.path
        st.load.__defaults__ = (self.path,)
        st.save.__defaults__ = (self.path,)

    def tearDown(self):
        st.DEFAULT_PATH = self._old
        st.load.__defaults__ = (self._old,)
        st.save.__defaults__ = (self._old,)
        self.tmp.cleanup()

    def apply(self, changes, now=1000.0, delay=None):
        state = st.load()
        visible = st.schedule(state, changes, now, delay)
        st.save(state)
        return visible


class StateModelTests(StateFile):
    def test_default_everything_on_mains(self):
        snap = st.snapshot(st.load(), 1000.0)
        for ups in st.UPS_IDS:
            self.assertEqual(snap[ups]["output_source"], st.OUTPUT_NORMAL)
        self.assertTrue(snap["pdu-a"]["powered"] and snap["pdu-b"]["powered"])
        self.assertTrue(snap["dc01-srv01"]["power_on"])

    def test_ups_down_takes_its_branch_only(self):
        self.apply(st.cmd_ups_down("ups-b"))
        snap = st.snapshot(st.load(), 1001.0)
        self.assertEqual(snap["ups-b"]["output_source"], st.OUTPUT_NONE)
        self.assertFalse(snap["pdu-b"]["powered"])
        self.assertFalse(snap["pdu-b"]["input_ok"])
        self.assertTrue(snap["pdu-a"]["powered"])
        self.assertEqual(snap["dc01-srv01"]["psu_ok"], {"PSU A": True, "PSU B": False})
        self.assertTrue(snap["dc01-srv01"]["power_on"])

    def test_battery_counts_down_then_low_then_depleted(self):
        self.apply(st.cmd_on_battery("ups-a", 1000.0, runtime=600), now=1000.0)
        state = st.load()
        r = st.snapshot(state, 1100.0)["ups-a"]
        self.assertEqual((r["output_source"], r["battery_status"]), (st.OUTPUT_BATTERY, st.BATTERY_NORMAL))
        self.assertEqual(r["minutes_remaining"], 8)
        self.assertEqual(r["seconds_on_battery"], 100)
        r = st.snapshot(state, 1400.0)["ups-a"]
        self.assertEqual(r["battery_status"], st.BATTERY_LOW)
        r = st.snapshot(state, 1700.0)["ups-a"]
        self.assertEqual((r["output_source"], r["battery_status"]), (st.OUTPUT_NONE, st.BATTERY_DEPLETED))
        self.assertFalse(st.snapshot(state, 1700.0)["pdu-a"]["powered"])

    def test_blackout_runs_out_and_server_goes_off(self):
        changes = {}
        for ups in st.UPS_IDS:
            changes.update(st.cmd_on_battery(ups, 1000.0, runtime=60))
        self.apply(changes)
        state = st.load()
        self.assertTrue(st.snapshot(state, 1030.0)["dc01-srv01"]["power_on"])
        self.assertFalse(st.snapshot(state, 1061.0)["dc01-srv01"]["power_on"])

    def test_delay_hides_the_change_until_visible_time(self):
        visible = self.apply(st.cmd_pdu("pdu-a", False), now=1000.0, delay=60)
        self.assertEqual(visible, 1060.0)
        state = st.load()
        self.assertTrue(st.snapshot(state, 1059.0)["pdu-a"]["switch_on"])
        self.assertFalse(st.snapshot(state, 1060.0)["pdu-a"]["switch_on"])

    def test_normal_restores_everything(self):
        self.apply(st.cmd_ups_down("ups-a"))
        self.apply(st.cmd_normal(1001.0), now=1001.0)
        snap = st.snapshot(st.load(), 1002.0)
        self.assertTrue(all(snap[u]["has_output"] for u in st.UPS_IDS))

    def test_unknown_device_is_rejected(self):
        with self.assertRaises((KeyError, ValueError)):
            st.schedule(st.load(), {"ups-z": {"mode": "off"}}, 1000.0)


class Dc05StateTests(StateFile):
    def test_switch_down_takes_both_server_nics_down(self):
        self.apply(st.cmd_switch(False))
        snap = st.snapshot(st.load(), 1001.0)
        self.assertFalse(snap["sw-01"]["alive"])
        self.assertEqual(snap["dc01-srv01"]["nic_link"], {"NIC1": False, "NIC2": False})
        self.assertTrue(snap["dc01-srv01"]["power_on"])

    def test_port_down_breaks_one_link_keeps_admin_up(self):
        self.apply(st.cmd_port(1, False))
        snap = st.snapshot(st.load(), 1001.0)
        port = snap["sw-01"]["ports"][1]
        self.assertEqual((port["admin"], port["oper"]), (st.IF_UP, st.IF_DOWN))
        self.assertEqual(snap["dc01-srv01"]["nic_link"], {"NIC1": False, "NIC2": True})
        self.assertEqual(snap["sw-01"]["ports"][3]["admin"], st.IF_DOWN, "unused port stays admin down")

    def test_switch_dies_without_power_on_both_feeds(self):
        self.apply({**st.cmd_pdu("pdu-a", False), **st.cmd_pdu("pdu-b", False)})
        snap = st.snapshot(st.load(), 1001.0)
        self.assertFalse(snap["sw-01"]["alive"])
        self.assertFalse(snap["dc01-srv01"]["power_on"])
        self.assertEqual(snap["dc01-srv01"]["gpu"]["temp"], 0)

    def test_gpu_and_rack_environment(self):
        self.apply({**st.cmd_gpu(hot=True, ecc=2), **st.cmd_env(temp=38, humidity=85)})
        snap = st.snapshot(st.load(), 1001.0)
        gpu = snap["dc01-srv01"]["gpu"]
        self.assertEqual((gpu["temp"], gpu["ecc_uncorrectable"], gpu["health"]),
                         (st.GPU_TEMP_HOT, 2, "Critical"))
        self.assertEqual(snap["rack-01-env"], {"temp": 38.0, "humidity": 85.0})
        self.apply(st.cmd_normal(1002.0), now=1002.0)
        snap = st.snapshot(st.load(), 1003.0)
        self.assertEqual(snap["dc01-srv01"]["gpu"]["temp"], st.GPU_TEMP_NORMAL)
        self.assertEqual(snap["rack-01-env"]["temp"], st.DEFAULT_TEMP_C)

    def test_old_state_file_without_dc05_fields_still_loads(self):
        self.path.write_text(json.dumps({"version": 1, "delay": 0, "pending": [],
                                         "devices": {"dc01-srv01": {"power": "on"}}}))
        snap = st.snapshot(st.load(), 1000.0)
        self.assertEqual(snap["dc01-srv01"]["gpu"]["temp"], st.GPU_TEMP_NORMAL)
        self.assertTrue(snap["sw-01"]["alive"])


class SnmpPassPersistTests(StateFile):
    def talk(self, lines: list[str], ups="ups-a") -> list[str]:
        out = io.StringIO()
        snmp_pass.serve(ups, io.StringIO("\n".join(lines) + "\n"), out)
        return out.getvalue().splitlines()

    def test_ping_get_getnext_set(self):
        now = time.time()
        self.apply(st.cmd_on_battery("ups-a", now, runtime=900), now=now)
        reply = self.talk(["PING",
                           "get", f"{UPS_BASE}.4.1.0",
                           "get", f"{UPS_BASE}.9.9.0",
                           "getnext", f"{UPS_BASE}.2.4.0",
                           "getnext", f"{UPS_BASE}.4.1.0",
                           "set", f"{UPS_BASE}.4.1.0", "integer 3"])
        self.assertEqual(reply[0], "PONG")
        self.assertEqual(reply[1:4], [f"{UPS_BASE}.4.1.0", "integer", str(st.OUTPUT_BATTERY)])
        self.assertEqual(reply[4], "NONE")
        self.assertEqual(reply[5], f"{UPS_BASE}.4.1.0")       # next after .2.4.0
        self.assertEqual(reply[8], "NONE")                      # end of the UPS-MIB view
        self.assertEqual(reply[9], "not-writable")

    def test_getnext_from_the_root_walks_in_order(self):
        reply = self.talk(["getnext", ".1.3.6.1.2.1.33"], ups="ups-b")
        self.assertEqual(reply, [f"{UPS_BASE}.1.1.0", "string", "Moni DC-sim"])
        oids = sorted(snmp_pass.table("ups-b", 1000.0), key=snmp_pass.oid_key)
        self.assertEqual(oids[-1], f"{UPS_BASE[1:]}.4.1.0")

    def test_switch_if_mib_and_silence_without_power(self):
        reply = self.talk(["get", ".1.3.6.1.2.1.2.2.1.2.24", "get", ".1.3.6.1.2.1.2.2.1.8.1"], ups="sw-01")
        self.assertEqual(reply[:3], [".1.3.6.1.2.1.2.2.1.2.24", "string", "Gi1/0/24 uplink"])
        self.assertEqual(reply[5], str(st.IF_UP))
        self.apply(st.cmd_switch(False), now=0.0)
        self.assertEqual(self.talk(["getnext", ".1.3.6.1.2.1.2"], ups="sw-01"), ["NONE"])

    def test_rack_sensor_entity_sensor_mib(self):
        self.apply(st.cmd_env(temp=31.6), now=0.0)
        reply = self.talk(["get", ".1.3.6.1.2.1.99.1.1.1.1.1", "get", ".1.3.6.1.2.1.99.1.1.1.4.1",
                           "get", ".1.3.6.1.2.1.99.1.1.1.1.2"], ups="rack-01-env")
        self.assertEqual([reply[2], reply[5], reply[8]], ["8", "32", "9"])

    def test_name_is_the_ups_id(self):
        reply = self.talk(["get", f"{UPS_BASE}.1.5.0"], ups="ups-b")
        self.assertEqual(reply[2], "ups-b")


class RedfishTests(StateFile):
    def serve(self, device):
        srv = ThreadingHTTPServer(("127.0.0.1", 0), redfish.handler_for(device))
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.addCleanup(srv.shutdown)
        return f"http://127.0.0.1:{srv.server_address[1]}"

    def get(self, base, path):
        with urllib.request.urlopen(base + path, timeout=3) as resp:
            return json.load(resp)

    def test_pdu_switched_off_keeps_input_voltage(self):
        self.apply(st.cmd_pdu("pdu-b", False), now=0.0)
        base = self.serve("pdu-b")
        pdu = self.get(base, "/redfish/v1/PowerEquipment/RackPDUs/1")
        self.assertEqual(pdu["PowerState"], "Off")
        feed = self.get(base, "/redfish/v1/PowerEquipment/RackPDUs/1/Mains/AC1")
        self.assertEqual(feed["Voltage"]["Reading"], 230.0)

    def test_server_reports_lost_psu(self):
        self.apply(st.cmd_ups_down("ups-a"), now=0.0)
        base = self.serve("dc01-srv01")
        self.assertEqual(self.get(base, "/redfish/v1/Systems/1")["PowerState"], "On")
        psus = self.get(base, "/redfish/v1/Chassis/1/Power")["PowerSupplies"]
        self.assertEqual([p["Status"]["Health"] for p in psus], ["Critical", "OK"])

    def test_server_reports_nics_and_gpu(self):
        self.apply({**st.cmd_port(2, False), **st.cmd_gpu(hot=True)}, now=0.0)
        base = self.serve("dc01-srv01")
        nic2 = self.get(base, "/redfish/v1/Systems/1/EthernetInterfaces/NIC2")
        self.assertEqual(nic2["LinkStatus"], "LinkDown")
        gpu = self.get(base, "/redfish/v1/Systems/1/Processors/GPU0")
        self.assertEqual((gpu["ProcessorType"], gpu["Status"]["Health"]), ("GPU", "Warning"))
        metrics = self.get(base, "/redfish/v1/Systems/1/Processors/GPU0/ProcessorMetrics")
        self.assertEqual(metrics["TemperatureCelsius"], st.GPU_TEMP_HOT)

    def test_unknown_path_is_404(self):
        base = self.serve("pdu-a")
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            self.get(base, "/redfish/v1/Nope")
        self.assertEqual(ctx.exception.code, 404)


class SimctlTests(unittest.TestCase):
    def run_simctl(self, *args, state):
        env = {**os.environ, "DCSIM_STATE": str(state)}
        return subprocess.run([sys.executable, str(ROOT / "simctl"), "--state", str(state), *args],
                              capture_output=True, text=True, env=env, check=True).stdout

    def test_commands_write_the_state_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "state.json"
            self.run_simctl("delay", "30", state=path)
            out = self.run_simctl("ups-down", "ups-b", state=path)
            self.assertIn("+30s", out)
            saved = json.loads(path.read_text())
            self.assertEqual(saved["delay"], 30)
            self.assertEqual(saved["pending"][-1]["changes"]["ups-b"]["mode"], "off")
            self.run_simctl("normal", "--delay", "0", state=path)
            snap = st.snapshot(st.load(path))
            self.assertTrue(snap["pdu-b"]["powered"])
            for args in (("temp", "38"), ("humidity", "85"), ("gpu-hot",), ("gpu-ecc", "3"),
                         ("port-down", "1"), ("switch-down",)):
                self.run_simctl(*args, "--delay", "0", state=path)
            snap = st.snapshot(st.load(path))
            self.assertEqual(snap["rack-01-env"]["temp"], 38.0)
            self.assertFalse(snap["sw-01"]["alive"])
            self.assertEqual(snap["dc01-srv01"]["gpu"]["ecc_uncorrectable"], 3)
            out = self.run_simctl("status", state=path)
            self.assertIn("rack-01-env", out)
            self.assertIn("GPU0", out)


if __name__ == "__main__":
    unittest.main()
