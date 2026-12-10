#!/bin/sh
set -eu

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v db_name="$POSTGRES_DB" \
  -v app_pw="$WORKLOAD_PG_APP_PASSWORD" \
  -v exp_pw="$WORKLOAD_PG_EXPORTER_PASSWORD" \
  -v bk_pw="$WORKLOAD_PG_BACKUP_PASSWORD" \
  -f /etc/moni-pg-init/01-roles.sql
