#!/bin/sh
# INF-01: Render strict scram-sha-256 pg_hba.conf before delegating to docker-entrypoint.sh.
# Guarantees zero wildcard CIDR lines and allows remote logins ONLY from CLOUD_TAILSCALE_IP/32
# for catalog_app and order_app.
set -eu

DB_NAME="${POSTGRES_DB:?POSTGRES_DB required}"
EC2_TS_IP="${CLOUD_TAILSCALE_IP:?CLOUD_TAILSCALE_IP required}"

case "$EC2_TS_IP" in
  0.0.0.0|::*|*/*|*" "*|CHANGE_ME*)
    echo "[ERROR] Invalid CLOUD_TAILSCALE_IP='$EC2_TS_IP' (must be a single host IP, never 0.0.0.0 or CIDR)" >&2
    exit 1
    ;;
esac

HBA_PATH="/tmp/moni_pg_hba.conf"
cat > "$HBA_PATH" <<EOF
# Managed by Moni INF-01 — zero wildcard CIDR rules
# TYPE  DATABASE        USER                    ADDRESS                 METHOD
local   all             all                                             scram-sha-256
host    all             exporter,backup         samenet                 scram-sha-256
host    ${DB_NAME}      catalog_app,order_app   ${EC2_TS_IP}/32         scram-sha-256
EOF

chmod 0600 "$HBA_PATH"
if [ "$(id -u)" = "0" ]; then
  chown postgres:postgres "$HBA_PATH"
fi

exec docker-entrypoint.sh "$@"
