#!/usr/bin/env bash
# Real non-simulated Step 2 scenario (ML-02): gradual multi-modal PostgreSQL degradation on VM2
# followed by a brief outage, exercising Prometheus metrics + Alloy/Loki logs + DAG E3 precursors.
#
# Phase 1 (DEGRADE_S, default 210s):
#   - PostgreSQL stays UP (pg_up == 1) and container RAM stays ~56% (< 70% static ContainerHighMemory),
#     so static threshold alerts remain completely silent.
#   - Failing SQL statements emit real PostgreSQL ERROR lines into Docker logs -> Alloy -> Loki
#     ({host="workload-vm2", service="postgres"}), while container working-set memory rises moderately.
#   - Moni-ML Step 2 MultimodalIsolationForest triggers ServiceMultimodalAnomaly@workload-db early.
# Phase 2 (OUTAGE_S, default 75s):
#   - Stops postgres briefly so WorkloadDatabaseDown (for: 1m) fires and Correlation Engine attaches
#     ServiceMultimodalAnomaly@workload-db as "Dấu hiệu từ trước" (E3 precursor), then self-heals.

set -euo pipefail

DEGRADE_S="${1:-210}"
OUTAGE_S="${2:-75}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../.." && pwd)"
cd "$ROOT_DIR"

cleanup() {
  sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T postgres \
    sh -c "pkill -x dd 2>/dev/null || true; pkill -x sleep 2>/dev/null || true" >/dev/null 2>&1 || true
  sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres >/dev/null 2>&1 || true
}
trap 'cleanup; exit 130' INT TERM
trap 'cleanup' EXIT

echo "db-degrade: phase 1 (${DEGRADE_S}s) — moderate container RAM (~56%) + real PostgreSQL ERROR logs to Loki"

# Hold ~56% of postgres cgroup memory limit (safely below 70% static ContainerHighMemory rule)
sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T -d postgres sh -c '
  if [ -r /sys/fs/cgroup/memory.max ]; then
    max=$(cat /sys/fs/cgroup/memory.max)
    cur=$(cat /sys/fs/cgroup/memory.current)
  else
    max=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes)
    cur=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes)
  fi
  hold=$(( max * 56 / 100 - cur ))
  if [ "$hold" -gt 4194304 ]; then
    dd if=/dev/zero bs="$hold" count=1 2>/dev/null | sleep "'"$DEGRADE_S"'" || true
  fi
' || true

end_ts=$(( $(date +%s) + DEGRADE_S ))
round=0
while (( $(date +%s) < end_ts )); do
  round=$(( round + 1 ))
  # Emit 5 real failing queries every 15s (~20 ERROR lines/min in postgres server logs -> Alloy -> Loki)
  # Pass PGPASSWORD from container env (--auth-local=scram-sha-256 requires password even on Unix socket)
  sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T postgres sh -c '
    for i in 1 2 3 4 5; do
      PGPASSWORD="$POSTGRES_PASSWORD" psql -w -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT 1/0;" >/dev/null 2>&1 || true
    done
  ' || true
  echo "db-degrade: round=${round} emitted 5 postgres SQL error events"
  sleep 15
done

if (( OUTAGE_S > 0 )); then
  echo "db-degrade: phase 2 (${OUTAGE_S}s) — stopping postgres to verify WorkloadDatabaseDown + E3 precursor"
  sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop postgres
  sleep "$OUTAGE_S"
  sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres
fi

echo "db-degrade: completed and restored postgres"
