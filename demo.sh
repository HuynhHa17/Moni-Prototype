#!/usr/bin/env bash
# Unified fault-injection, preflight, status, and reset CLI for Moni-Prototype.
# Used both interactively during demos/smoke-tests and programmatically by src/tools/eval_benchmark.py.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

DRY_RUN=0
VM2_SSH="${VM2_SSH:-}"
EC2_SSH="${EC2_SSH:-}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
ADMIN_URL="${ADMIN_URL:-http://127.0.0.1:9999}"
ENV_FILE=".env"

usage() {
  cat <<'EOF'
Usage:
  ./demo.sh [options] preflight
  ./demo.sh [options] status
  ./demo.sh [options] reset
  ./demo.sh [options] <scenario> [start|stop]

Options:
  --dry-run              Print commands without executing any mutation
  --vm2-ssh <user@host>  Execute VM2 actions over SSH (omit when running directly on VM2)
  --ec2-ssh <user@host>  Execute EC2 actions over SSH (omit when running directly on EC2)
  --prom-url <url>       Prometheus base URL on VM1 (default: http://127.0.0.1:9090)
  --admin-url <url>      items-api fault admin URL (default: http://127.0.0.1:9999)
  --env-file <path>      Environment file (default: .env)
  -h, --help             Show this help message

Scenarios (aliases in parentheses):
  cpu-high            (host_high_cpu)            Sustained CPU > 85% on VM2
  disk-full           (disk_almost_full)         Fill isolated 256 MiB loopback /mnt/moni-disktest to 95%
  nginx-down          (nginx_outage)             Stop Nginx reverse proxy container on VM2
  app-down            (items_api_outage)         Stop items-api container on VM2
  db-down             (db_outage)                Stop PostgreSQL container on VM2 (/livez=200, /readyz=503)
  exporter-down                                  Stop cAdvisor on VM2 (verifies UNKNOWN vs DOWN)
  slo-5xx             (slo_5xx_burn)             Inject 25% HTTP 500 error rate via /admin/fault
  latency-high                                   Inject 650ms HTTP latency via /admin/fault
  vpn-cut             (vpn_tunnel_cut)           Bring Tailscale tunnel down on VM1 (public HTTPS stays 200)
  vpn-and-cloud-down  (vpn_cut_with_cloud_down)  Stop Cloud items-api on EC2 + cut Tailscale on VM1
  caddy-down                                     Stop public Caddy reverse proxy on EC2
  engine-down                                    Stop Engine webhook on VM1 (triggers EngineFailOpenRelay)
  engine-db-down                                 Stop Engine PostgreSQL on VM1 (moni_engine_ready=0 -> Fail-Open)
  dc-ups-single                                  Simulated DC: put ups-a on battery (AT_RISK + TTL)
  dc-blackout         (dc_2n_blackout)           Simulated DC: utility mains blackout across both UPS A & B
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    --vm2-ssh)
      VM2_SSH="${2:-}"
      shift 2
      ;;
    --ec2-ssh)
      EC2_SSH="${2:-}"
      shift 2
      ;;
    --prom-url)
      PROM_URL="${2:-}"
      shift 2
      ;;
    --admin-url)
      ADMIN_URL="${2:-}"
      shift 2
      ;;
    --env-file)
      ENV_FILE="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      break
      ;;
  esac
done

CMD="${1:-}"
ACTION="${2:-start}"

if [[ -z "$CMD" ]]; then
  usage >&2
  exit 2
fi

if [[ -f "$ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$ENV_FILE" 2>/dev/null || true
  set +a
fi

FAULT_TOKEN="${WORKLOAD_FAULT_TOKEN:-${FAULT_TOKEN:-}}"

run_local() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] %s\n' "$*"
    return 0
  fi
  bash -c "$*"
}

run_vm2() {
  local script="$1"
  if [[ -n "$VM2_SSH" ]]; then
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '[DRY-RUN][SSH %s] %s\n' "$VM2_SSH" "$script"
      return 0
    fi
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$VM2_SSH" "$script"
  else
    run_local "$script"
  fi
}

run_ec2() {
  local script="$1"
  if [[ -n "$EC2_SSH" ]]; then
    if [[ "$DRY_RUN" -eq 1 ]]; then
      printf '[DRY-RUN][SSH %s] %s\n' "$EC2_SSH" "$script"
      return 0
    fi
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$EC2_SSH" "$script"
  else
    run_local "$script"
  fi
}

post_fault() {
  local payload="$1"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][HTTP POST %s/admin/fault] %s\n' "${ADMIN_URL%/}" "$payload"
    return 0
  fi
  if [[ -z "$FAULT_TOKEN" ]]; then
    echo "[ERROR] WORKLOAD_FAULT_TOKEN is required for /admin/fault injection." >&2
    exit 1
  fi
  if [[ -n "$VM2_SSH" && "$ADMIN_URL" == "http://127.0.0.1:9999" ]]; then
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$VM2_SSH" \
      "cd ~/Moni-Prototype && source .env && curl -fsS -X POST '${ADMIN_URL%/}/admin/fault' -H \"Authorization: Bearer \${WORKLOAD_FAULT_TOKEN}\" -H 'Content-Type: application/json' -d '$payload' && echo"
  else
    curl -fsS -X POST "${ADMIN_URL%/}/admin/fault" \
      -H "Authorization: Bearer ${FAULT_TOKEN}" \
      -H "Content-Type: application/json" \
      -d "$payload" && echo
  fi
}

clear_fault() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][HTTP DELETE %s/admin/fault]\n' "${ADMIN_URL%/}"
    return 0
  fi
  if [[ -n "$VM2_SSH" && "$ADMIN_URL" == "http://127.0.0.1:9999" ]]; then
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$VM2_SSH" \
      "cd ~/Moni-Prototype && source .env && if [ -n \"\${WORKLOAD_FAULT_TOKEN:-}\" ]; then curl -fsS -X DELETE '${ADMIN_URL%/}/admin/fault' -H \"Authorization: Bearer \${WORKLOAD_FAULT_TOKEN}\" >/dev/null || true; fi"
  elif [[ -n "$FAULT_TOKEN" ]]; then
    curl -fsS -X DELETE "${ADMIN_URL%/}/admin/fault" \
      -H "Authorization: Bearer ${FAULT_TOKEN}" >/dev/null || true
  fi
}

do_preflight() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] Check Prometheus targets & non-Watchdog alerts at %s\n' "$PROM_URL"
    printf '[DRY-RUN] Check Engine /health on VM1\n'
    return 0
  fi
  python3 - "$PROM_URL" <<'PY'
import json, sys, urllib.request
prom = sys.argv[1].rstrip("/")
with urllib.request.urlopen(f"{prom}/api/v1/targets", timeout=5) as r:
    targets = json.loads(r.read().decode())["data"]["activeTargets"]
down = [f"{t['labels'].get('job')}/{t['labels'].get('host','-')}" for t in targets if t.get("health") != "up"]
with urllib.request.urlopen(f"{prom}/api/v1/alerts", timeout=5) as r:
    alerts = json.loads(r.read().decode())["data"]["alerts"]
firing = [a["labels"].get("alertname") for a in alerts if a.get("state") == "firing" and a["labels"].get("alertname") != "Watchdog"]
print(f"Active Prometheus targets: {len(targets)} (down: {len(down)})")
if down:
    print("DOWN targets:", ", ".join(down), file=sys.stderr)
    sys.exit(1)
if firing:
    print("Active non-Watchdog alerts:", ", ".join(firing), file=sys.stderr)
    sys.exit(1)
print("Preflight OK: all scrape targets UP and 0 non-Watchdog alerts firing.")
PY
  sudo docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T webhook \
    python -c "import json, sys, urllib.request; d = json.loads(urllib.request.urlopen('http://127.0.0.1:8080/health', timeout=5).read().decode()); print('Engine /health:', d['status'], 'db:', d['db']); sys.exit(0 if d.get('status')=='ok' and d.get('db')=='ok' else 1)"
}

do_status() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] Query active alerts at %s and open incidents in PostgreSQL\n' "$PROM_URL"
    return 0
  fi
  python3 - "$PROM_URL" <<'PY'
import json, sys, urllib.request
prom = sys.argv[1].rstrip("/")
with urllib.request.urlopen(f"{prom}/api/v1/alerts", timeout=5) as r:
    alerts = json.loads(r.read().decode())["data"]["alerts"]
print("=== Prometheus Alerts (excluding Watchdog) ===")
shown = 0
for a in alerts:
    name = a["labels"].get("alertname")
    if name == "Watchdog":
        continue
    shown += 1
    print(f" - [{a.get('state')}] {name} host={a['labels'].get('host','-')} service={a['labels'].get('service','-')}")
if shown == 0:
    print(" (none)")
PY
  echo "=== Recent Incidents in Engine PostgreSQL ==="
  sudo docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
    psql -U "${POSTGRES_USER:-moni}" -d "${POSTGRES_DB:-moni_history}" \
    -c "SELECT id, status, severity, root_cause, t0, resolved_at FROM incidents ORDER BY id DESC LIMIT 8;" || true
}

do_reset() {
  echo "Resetting all fault injections and restoring normal lab state..."
  clear_fault || true
  run_vm2 "pkill -f cpu-load.sh 2>/dev/null || true"
  run_vm2 "cd ~/Moni-Prototype && if [ -d /mnt/moni-disktest ]; then sudo bash deploy/vm2-workload/chaos/disktest.sh clean || true; fi"
  run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres items-api nginx cadvisor node-exporter postgres-exporter pg-backup >/dev/null 2>&1 || true"
  run_vm2 "cd ~/Moni-Prototype && if [ -f deploy/dc-sim/state/state.json ]; then python3 src/dcsim/simctl normal || true; fi"
  if [[ -n "$EC2_SSH" ]]; then
    run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start items-api >/dev/null 2>&1 || true; sudo systemctl start caddy 2>/dev/null || true"
  fi
  run_local "if command -v tailscale >/dev/null 2>&1; then sudo tailscale up >/dev/null 2>&1 || true; fi"
  run_local "if [ -f deploy/vm1-monitoring/compose.yaml ]; then sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start postgres webhook alertmanager prometheus >/dev/null 2>&1 || true; fi"
  echo "Reset complete."
}

case "$CMD" in
  preflight)
    do_preflight
    exit 0
    ;;
  status)
    do_status
    exit 0
    ;;
  reset)
    do_reset
    exit 0
    ;;
esac

if [[ "$ACTION" != "start" && "$ACTION" != "stop" ]]; then
  echo "[ERROR] Scenario action must be 'start' or 'stop' (got '${ACTION}')" >&2
  exit 2
fi

case "$CMD" in
  cpu-high|host_high_cpu)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && nohup bash deploy/vm2-workload/chaos/cpu-load.sh -d 240 >/dev/null 2>&1 &"
    else
      run_vm2 "pkill -f cpu-load.sh || true"
    fi
    ;;

  disk-full|disk_almost_full)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo bash deploy/vm2-workload/chaos/disktest.sh setup && sudo bash deploy/vm2-workload/chaos/disktest.sh fill 95"
    else
      run_vm2 "cd ~/Moni-Prototype && sudo bash deploy/vm2-workload/chaos/disktest.sh clean"
    fi
    ;;

  nginx-down|nginx_outage)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop nginx"
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start nginx"
    fi
    ;;

  app-down|items_api_outage)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop items-api"
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start items-api"
    fi
    ;;

  db-down|db_outage)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop postgres"
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres"
    fi
    ;;

  exporter-down)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop cadvisor"
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start cadvisor"
    fi
    ;;

  slo-5xx|slo_5xx_burn)
    if [[ "$ACTION" == "start" ]]; then
      post_fault '{"error_rate": 0.25, "ttl_s": 300}'
    else
      clear_fault
    fi
    ;;

  latency-high)
    if [[ "$ACTION" == "start" ]]; then
      post_fault '{"latency_ms": 650, "ttl_s": 300}'
    else
      clear_fault
    fi
    ;;

  vpn-cut|vpn_tunnel_cut)
    if [[ "$ACTION" == "start" ]]; then
      run_local "sudo tailscale down"
    else
      run_local "sudo tailscale up"
    fi
    ;;

  vpn-and-cloud-down|vpn_cut_with_cloud_down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml stop items-api"
      run_local "sudo tailscale down"
    else
      run_local "sudo tailscale up"
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start items-api"
    fi
    ;;

  caddy-down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "sudo systemctl stop caddy"
    else
      run_ec2 "sudo systemctl start caddy"
    fi
    ;;

  engine-down)
    if [[ "$ACTION" == "start" ]]; then
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml stop webhook"
    else
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start webhook"
    fi
    ;;

  engine-db-down)
    if [[ "$ACTION" == "start" ]]; then
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml stop postgres"
    else
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start postgres"
    fi
    ;;

  dc-ups-single)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && python3 src/dcsim/simctl on-battery ups-a --runtime 900"
    else
      run_vm2 "cd ~/Moni-Prototype && python3 src/dcsim/simctl normal"
    fi
    ;;

  dc-blackout|dc_2n_blackout)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && python3 src/dcsim/simctl blackout"
    else
      run_vm2 "cd ~/Moni-Prototype && python3 src/dcsim/simctl normal"
    fi
    ;;

  *)
    echo "[ERROR] Unknown scenario: ${CMD}" >&2
    usage >&2
    exit 2
    ;;
esac
