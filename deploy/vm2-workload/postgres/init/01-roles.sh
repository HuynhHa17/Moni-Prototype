#!/bin/sh
set -eu

export PGPASSWORD="${PGPASSWORD:-$POSTGRES_PASSWORD}"

psql -v ON_ERROR_STOP=1 \
  --username "$POSTGRES_USER" \
  --dbname "$POSTGRES_DB" \
  -v db_name="$POSTGRES_DB" \
  -v catalog_pw="$WORKLOAD_PG_CATALOG_PASSWORD" \
  -v order_pw="$WORKLOAD_PG_ORDER_PASSWORD" \
  -v exp_pw="$WORKLOAD_PG_EXPORTER_PASSWORD" \
  -v bk_pw="$WORKLOAD_PG_BACKUP_PASSWORD" \
  -f /etc/moni-pg-init/01-roles.sql
