#!/bin/sh
set -eu

# Initialize PostgreSQL 16 streaming replica via pg_basebackup on first boot.
if [ ! -s "$PGDATA/PG_VERSION" ]; then
  echo "Initializing streaming replica from ${PRIMARY_HOST}:${PRIMARY_PORT:-5432}..."
  rm -rf "${PGDATA:?}"/*
  export PGPASSWORD="${WORKLOAD_PG_REPL_PASSWORD:?WORKLOAD_PG_REPL_PASSWORD is required}"
  until pg_basebackup \
    -h "${PRIMARY_HOST:?PRIMARY_HOST is required}" \
    -p "${PRIMARY_PORT:-5432}" \
    -U "${WORKLOAD_PG_REPL_USER:-replicator}" \
    -D "$PGDATA" \
    -Fp -Xs -R -P; do
    echo "Waiting for primary ${PRIMARY_HOST}:${PRIMARY_PORT:-5432}..."
    sleep 3
  done
  chown -R postgres:postgres "$PGDATA"
  chmod 700 "$PGDATA"
fi

exec docker-entrypoint.sh postgres \
  -c hot_standby=on \
  -c shared_buffers=64MB \
  -c work_mem=4MB \
  -c max_connections=30 \
  -c listen_addresses=127.0.0.1
