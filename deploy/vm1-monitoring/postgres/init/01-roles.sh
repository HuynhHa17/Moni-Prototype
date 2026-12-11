#!/bin/sh
set -eu

export PGPASSWORD="${PGPASSWORD:-$POSTGRES_PASSWORD}"

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v db_name="$POSTGRES_DB" \
  -v gf_ro_pw="$GRAFANA_PG_PASSWORD" \
  -f /etc/moni-pg-init/01-roles.sql
