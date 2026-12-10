#!/bin/sh
set -eu

BACKUP_DIR="${BACKUP_DIR:-/backups}"
TEXTFILE_DIR="${TEXTFILE_DIR:-/textfile}"
KEEP_COUNT="${BACKUP_KEEP_COUNT:-7}"
INTERVAL_SECONDS="${BACKUP_INTERVAL_SECONDS:-86400}"
PGHOST="${PGHOST:-postgres}"
PGPORT="${PGPORT:-5432}"
PGDATABASE="${POSTGRES_DB:-shop_db}"
PGUSER="${POSTGRES_USER:-backup}"
export PGPASSWORD="${POSTGRES_PASSWORD:-}"

mkdir -p "$BACKUP_DIR" "$TEXTFILE_DIR"

STOP=0
trap 'STOP=1' TERM INT

LAST_SUCCESS_TS=0
PROM_FILE="$TEXTFILE_DIR/pg_backup.prom"
if [ -f "$PROM_FILE" ]; then
  prev=$(awk '/^moni_pg_backup_last_success_timestamp_seconds / {print $2}' "$PROM_FILE" 2>/dev/null || true)
  if [ -n "${prev:-}" ]; then
    LAST_SUCCESS_TS="$prev"
  fi
fi

write_metrics() {
  status="$1"
  size_bytes="$2"
  retained="$3"
  attempt_ts="$4"
  tmp_prom="$TEXTFILE_DIR/.pg_backup.prom.$$"
  cat > "$tmp_prom" <<EOF
# HELP moni_pg_backup_last_success_timestamp_seconds Unix timestamp of the most recent verified pg_dump archive.
# TYPE moni_pg_backup_last_success_timestamp_seconds gauge
moni_pg_backup_last_success_timestamp_seconds ${LAST_SUCCESS_TS}
# HELP moni_pg_backup_last_attempt_timestamp_seconds Unix timestamp of the most recent pg_dump attempt.
# TYPE moni_pg_backup_last_attempt_timestamp_seconds gauge
moni_pg_backup_last_attempt_timestamp_seconds ${attempt_ts}
# HELP moni_pg_backup_last_status Result of the most recent pg_dump run (1 = ok, 0 = failed).
# TYPE moni_pg_backup_last_status gauge
moni_pg_backup_last_status ${status}
# HELP moni_pg_backup_last_size_bytes Size in bytes of the most recent verified pg_dump archive.
# TYPE moni_pg_backup_last_size_bytes gauge
moni_pg_backup_last_size_bytes ${size_bytes}
# HELP moni_pg_backup_retained_files Number of pg_dump archives currently retained on disk.
# TYPE moni_pg_backup_retained_files gauge
moni_pg_backup_retained_files ${retained}
EOF
  chmod 0644 "$tmp_prom"
  mv "$tmp_prom" "$PROM_FILE"
}

run_backup() {
  now_epoch=$(date -u +%s)
  stamp=$(date -u +%Y%m%dT%H%M%SZ)
  tmp_dump="$BACKUP_DIR/.${PGDATABASE}_${stamp}.dump.tmp"
  final_dump="$BACKUP_DIR/${PGDATABASE}_${stamp}.dump"

  if pg_dump -Fc -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" -f "$tmp_dump" \
     && pg_restore --list "$tmp_dump" >/dev/null 2>&1; then
    mv "$tmp_dump" "$final_dump"
    LAST_SUCCESS_TS="$now_epoch"
    size_bytes=$(wc -c < "$final_dump" | tr -d ' ')

    # Prune oldest archives beyond KEEP_COUNT
    old_files=$(ls -1t "$BACKUP_DIR"/${PGDATABASE}_*.dump 2>/dev/null | tail -n +"$((KEEP_COUNT + 1))" || true)
    for f in $old_files; do
      rm -f "$f"
    done
    retained=$(ls -1 "$BACKUP_DIR"/${PGDATABASE}_*.dump 2>/dev/null | wc -l | tr -d ' ')
    write_metrics 1 "$size_bytes" "$retained" "$now_epoch"
    echo "[pg-backup] ok file=$final_dump size=$size_bytes retained=$retained"
  else
    rm -f "$tmp_dump"
    retained=$(ls -1 "$BACKUP_DIR"/${PGDATABASE}_*.dump 2>/dev/null | wc -l | tr -d ' ')
    write_metrics 0 0 "$retained" "$now_epoch"
    echo "[pg-backup] ERROR pg_dump failed at $stamp" >&2
    return 1
  fi
}

# Wait briefly for PostgreSQL readiness on initial start
attempt=0
while [ "$STOP" -eq 0 ] && [ "$attempt" -lt 15 ]; do
  if pg_isready -h "$PGHOST" -p "$PGPORT" -U "$PGUSER" -d "$PGDATABASE" >/dev/null 2>&1; then
    break
  fi
  attempt=$((attempt + 1))
  sleep 2
done

# A failed pg_dump is retried after BACKUP_RETRY_SECONDS (default 5 min), not a full interval.
while [ "$STOP" -eq 0 ]; do
  if run_backup; then wait_s="$INTERVAL_SECONDS"; else wait_s="${BACKUP_RETRY_SECONDS:-300}"; fi
  elapsed=0
  while [ "$STOP" -eq 0 ] && [ "$elapsed" -lt "$wait_s" ]; do sleep 5; elapsed=$((elapsed + 5)); done
done
