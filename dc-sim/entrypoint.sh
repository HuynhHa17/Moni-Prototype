#!/bin/sh
# One snmpd per UPS (UDP 1161 = ups-a, 1162 = ups-b) + the Redfish service.
set -eu
COMMUNITY="${DCSIM_SNMP_COMMUNITY:-public}"
PY="$(command -v python3)"
start_snmpd() {
  ups="$1"; port="$2"; dir="/tmp/snmpd-$ups"
  mkdir -p "$dir/persist"
  cat > "$dir/snmpd.conf" <<CONF
agentAddress udp:0.0.0.0:$port
rocommunity $COMMUNITY default -V upsview
view upsview included .1.3.6.1.2.1.1
view upsview included .1.3.6.1.2.1.33
sysName $ups
dontLogTCPWrappersConnects yes
sysDescr Moni DC-sim UPS $ups
pass_persist .1.3.6.1.2.1.33 $PY -m dcsim.snmp_pass $ups
CONF
  MIBS="" MIBDIRS=/nonexistent SNMP_PERSISTENT_DIR="$dir/persist" snmpd -f -Lo -C -I -smux -c "$dir/snmpd.conf" -p "$dir/snmpd.pid" &
}
start_snmpd ups-a "${DCSIM_PORT_UPS_A:-1161}"
start_snmpd ups-b "${DCSIM_PORT_UPS_B:-1162}"
exec "$PY" -m dcsim.redfish
