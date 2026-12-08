#!/bin/sh
# One snmpd per SNMP device (UDP 1161 ups-a, 1162 ups-b, 1163 rack-01-env,
# 1164 sw-01) + the Redfish service (TCP 8001-8003).
set -eu
COMMUNITY="${DCSIM_SNMP_COMMUNITY:-public}"
PY="$(command -v python3)"
start_snmpd() {
  dev="$1"; port="$2"; base="$3"; dir="/tmp/snmpd-$dev"
  mkdir -p "$dir/persist"
  cat > "$dir/snmpd.conf" <<CONF
agentAddress udp:0.0.0.0:$port
rocommunity $COMMUNITY default -V upsview
view upsview included .1.3.6.1.2.1.1
view upsview included $base
sysName $dev
dontLogTCPWrappersConnects yes
sysDescr Moni DC-sim $dev
pass_persist -p 1 $base $PY -m dcsim.snmp_pass $dev
CONF
  MIBS="" MIBDIRS=/nonexistent SNMP_PERSISTENT_DIR="$dir/persist" snmpd -f -Lo -C -I -smux,interfaces,ifTable,ifXTable -c "$dir/snmpd.conf" -p "$dir/snmpd.pid" &
}
start_snmpd ups-a "${DCSIM_PORT_UPS_A:-1161}" .1.3.6.1.2.1.33
start_snmpd ups-b "${DCSIM_PORT_UPS_B:-1162}" .1.3.6.1.2.1.33
start_snmpd rack-01-env "${DCSIM_PORT_ENV:-1163}" .1.3.6.1.2.1.99
start_snmpd sw-01 "${DCSIM_PORT_SWITCH:-1164}" .1.3.6.1.2.1.2
exec "$PY" -m dcsim.redfish
