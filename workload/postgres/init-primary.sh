#!/bin/sh
set -eu

# Configure WAL streaming replication user & pg_hba entries on primary init.
REPL_USER="${POSTGRES_REPLICATION_USER:-replicator}"
REPL_PASS="${POSTGRES_REPLICATION_PASSWORD:-}"

if [ -n "$REPL_PASS" ]; then
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    DO \$\$
    BEGIN
      IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '${REPL_USER}') THEN
        CREATE ROLE ${REPL_USER} WITH REPLICATION LOGIN PASSWORD '${REPL_PASS}';
      END IF;
    END
    \$\$;
EOSQL
fi

# Allow Tailscale CGNAT (100.64.0.0/10) and local Docker networks for replication & read-only checks.
cat >> "$PGDATA/pg_hba.conf" <<'EOF'
host replication all 100.64.0.0/10 scram-sha-256
host replication all 172.16.0.0/12 scram-sha-256
host all all 100.64.0.0/10 scram-sha-256
EOF
