#!/usr/bin/env bash
# Unified fault-injection, preflight, status, and reset CLI for Moni-Prototype (OPS-01, SEC-08).
# Used both interactively during demos/smoke-tests and programmatically by src/tools/eval_benchmark.py.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

DRY_RUN=0
VM2_SSH="${VM2_SSH:-}"
EC2_SSH="${EC2_SSH:-}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
CATALOG_ADMIN_URL="${CATALOG_ADMIN_URL:-http://127.0.0.1:9991}"
ORDER_ADMIN_URL="${ORDER_ADMIN_URL:-http://127.0.0.1:9992}"
PAYMENT_ADMIN_URL="${PAYMENT_ADMIN_URL:-http://127.0.0.1:9993}"
ADMIN_URL=""
ENV_FILE=".env"

LATENCY_PID_FILE="${ROOT_DIR}/.runtime/demo-latency-high.pid"
TRAFFIC_PID_FILE="${ROOT_DIR}/.runtime/demo-traffic-drop.pid"
WAN_SLOW_ARMED=0

cleanup_on_signal() {
  if [[ "$WAN_SLOW_ARMED" -eq 1 && "$DRY_RUN" -eq 0 ]]; then
    if [[ -n "$VM2_SSH" ]]; then
      ssh -o BatchMode=yes -o ConnectTimeout=10 "$VM2_SSH" "sudo tc qdisc del dev tailscale0 root 2>/dev/null || true" || true
    else
      sudo tc qdisc del dev tailscale0 root 2>/dev/null || true
    fi
  fi
}
trap cleanup_on_signal INT TERM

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
  --admin-url <url>      Override target service fault admin URL
  --env-file <path>      Environment file (default: .env)
  -h, --help             Show this help message

Hybrid Shoe Shop & Lab Scenarios (aliases in parentheses):
  vpn-cut             (vpn_tunnel_cut)           Cut Tailscale on EC2 (1 card: root=vpn-tunnel, IMPACTED=catalog-api,order-api,public-catalog,public-order; payment-mock UP)
  wan-slow            (wan_slow)                 Add 300ms netem delay ONLY on tailscale0 of VM2 (1 card: root=anomaly:catalog-api)
  db-down             (db_outage)                Stop PostgreSQL on VM2 (1 card: root=workload-db, IMPACTED=catalog-api,order-api,public-catalog,public-order)
  payment-fault       (payment_fault|slo-5xx)    Inject 40% 5xx on payment-mock :9993 (1 card via ENG-01: root=anomaly:payment-mock)
  catalog-slow        (catalog_slow|latency-high) Inject 650ms latency on catalog-api :9991, refreshed every 10m (1 card via ENG-01: root=anomaly:catalog-api)
  payment-down        (payment_outage)           Stop payment-mock container on EC2 (1 card: root=payment-mock, IMPACTED=order-api,public-order,public-payment; catalog-api UP)
  cpu-high            (host_high_cpu)            Sustained CPU > 85% on VM2 for 6 minutes (~4.5-5m to fire)
  cpu-anomaly         (cpu_usage_anomaly)        Moderate CPU ~55-60% (< 85% static) for 20 minutes (~14-15m to fire)
  disk-full           (disk_almost_full)         Fill isolated 256 MiB loopback /mnt/moni-disktest to 95%
  traffic-drop        (http_traffic_anomaly)     Stop traffic-gen on VM1 for ~20 minutes (~14-15m to fire)
  exporter-down                                  Stop cAdvisor on VM2 (verifies UNKNOWN vs DOWN)
  vpn-and-cloud-down  (vpn_cut_with_cloud_down)  Stop EC2 services + cut Tailscale (2 cards: vpn-tunnel & cloud-workload)
  caddy-down          (caddy_down)               Stop public Caddy on EC2 (1 card: root=cloud-ingress, IMPACTED=public-catalog,public-order,public-payment)
  engine-down                                    Stop Engine webhook on VM1 (triggers EngineFailOpenRelay)
  engine-db-down                                 Stop Engine PostgreSQL on VM1 (moni_engine_ready=0 -> Fail-Open)
  gpu-overheat        (gpu_overheat)             gpu-sim fan fault on GPU 0: temperature climbs past 85 degC (1 anomaly card at gpu-0)
  gpu-ecc             (gpu_ecc)                  gpu-sim double-bit ECC error on GPU 0, XID 48 (1 anomaly card at gpu-0)
  gpu-lost            (gpu_lost)                 gpu-sim GPU 0 falls off the bus: XID 79, then its series vanish (1 card: root=gpu-0)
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

FAULT_TOKEN_FILE="${CLOUD_FAULT_TOKEN_FILE:-${WORKLOAD_FAULT_TOKEN_FILE:-}}"
if [[ -n "$FAULT_TOKEN_FILE" && -f "$FAULT_TOKEN_FILE" ]]; then
  FAULT_TOKEN="$(tr -d '\r\n' < "$FAULT_TOKEN_FILE")"
else
  FAULT_TOKEN="${CLOUD_FAULT_TOKEN:-${WORKLOAD_FAULT_TOKEN:-${FAULT_TOKEN:-}}}"
fi

print_eta() {
  printf '[ETA] %s\n' "$1"
}

stop_pidfile() {
  local pidfile="$1"
  local label="${2:-background loop}"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] Stop %s (%s) if running\n' "$label" "$pidfile"
    return 0
  fi
  if [[ -f "$pidfile" ]]; then
    local pid
    pid="$(cat "$pidfile" 2>/dev/null || true)"
    if [[ -n "$pid" && "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
      pkill -P "$pid" 2>/dev/null || true
      kill "$pid" 2>/dev/null || true
      for _ in 1 2 3 4 5 6 7 8 9 10; do
        kill -0 "$pid" 2>/dev/null || break
        sleep 0.1
      done
    fi
    rm -f "$pidfile"
  fi
}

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
  local target_url="$1"
  local payload="$2"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][HTTP POST %s/admin/fault (header via 0600 file)] %s\n' "${target_url%/}" "$payload"
    return 0
  fi
  # SEC-08: pass Authorization header via mode-0600 temp file (`curl -H @file`)
  # so the fault token never appears in `ps` / `/proc/<pid>/cmdline`.
  if [[ -n "$EC2_SSH" && "$target_url" == http://127.0.0.1:* ]]; then
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$EC2_SSH" \
      "cd ~/Moni-Prototype && source .env && umask 077 && hdr=\$(mktemp) && trap 'rm -f \"\$hdr\"' EXIT && printf 'Authorization: Bearer %s\n' \"\${CLOUD_FAULT_TOKEN}\" > \"\$hdr\" && curl -fsS -X POST '${target_url%/}/admin/fault' -H @\"\$hdr\" -H 'Content-Type: application/json' -d '$payload' && echo"
  else
    if [[ -z "$FAULT_TOKEN" ]]; then
      echo "[ERROR] CLOUD_FAULT_TOKEN (or --fault-token-file) is required for /admin/fault injection." >&2
      exit 1
    fi
    local hdr_file
    hdr_file="$(umask 077 && mktemp)"
    printf 'Authorization: Bearer %s\n' "$FAULT_TOKEN" > "$hdr_file"
    local rc=0
    curl -fsS -X POST "${target_url%/}/admin/fault" \
      -H @"$hdr_file" \
      -H "Content-Type: application/json" \
      -d "$payload" && echo || rc=$?
    rm -f "$hdr_file"
    return "$rc"
  fi
}

# Part B: gpu-sim /fault on VM2, called from VM1 over WORKLOAD_IP. GPU_FAULT_TOKEN comes from
# .env and goes through a 0600 header file, never on the command line or in the output.
GPU_SIM_URL="${GPU_SIM_URL:-http://${WORKLOAD_IP:-127.0.0.1}:${GPU_SIM_PORT:-9400}}"
gpu_fault() {
  local kind="$1" action="$2"
  local payload="{\"gpu\": \"0\", \"type\": \"${kind}\", \"action\": \"${action}\"}"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][HTTP POST %s/fault (GPU_FAULT_TOKEN via 0600 file)] %s\n' "$GPU_SIM_URL" "$payload"
    return 0
  fi
  if [[ -z "${GPU_FAULT_TOKEN:-}" ]]; then
    echo "[ERROR] GPU_FAULT_TOKEN is empty in ${ENV_FILE}; gpu-sim answers 403." >&2
    exit 1
  fi
  local hdr_file rc=0
  hdr_file="$(umask 077 && mktemp)"
  printf 'Authorization: Bearer %s\n' "$GPU_FAULT_TOKEN" > "$hdr_file"
  curl -fsS -X POST "${GPU_SIM_URL}/fault" -H @"$hdr_file" -H 'Content-Type: application/json' -d "$payload" || rc=$?
  rm -f "$hdr_file"
  return "$rc"
}

clear_fault() {
  local target_url="$1"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][HTTP DELETE %s/admin/fault (header via 0600 file)]\n' "${target_url%/}"
    return 0
  fi
  if [[ -n "$EC2_SSH" && "$target_url" == http://127.0.0.1:* ]]; then
    ssh -o BatchMode=yes -o ConnectTimeout=10 "$EC2_SSH" \
      "cd ~/Moni-Prototype && source .env && if [ -n \"\${CLOUD_FAULT_TOKEN:-}\" ]; then umask 077 && hdr=\$(mktemp) && trap 'rm -f \"\$hdr\"' EXIT && printf 'Authorization: Bearer %s\n' \"\${CLOUD_FAULT_TOKEN}\" > \"\$hdr\" && curl -fsS -X DELETE '${target_url%/}/admin/fault' -H @\"\$hdr\" >/dev/null || true; fi"
  elif [[ -n "$FAULT_TOKEN" ]]; then
    local hdr_file
    hdr_file="$(umask 077 && mktemp)"
    printf 'Authorization: Bearer %s\n' "$FAULT_TOKEN" > "$hdr_file"
    curl -fsS -X DELETE "${target_url%/}/admin/fault" \
      -H @"$hdr_file" >/dev/null || true
    rm -f "$hdr_file"
  fi
}

start_latency_refresh_loop() {
  local target_url="$1"
  local payload='{"latency_ms": 650, "ttl_s": 900}'
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] Start background refresh loop (every 600s -> POST %s/admin/fault ttl_s=900, pidfile=%s)\n' "${target_url%/}" "$LATENCY_PID_FILE"
    return 0
  fi
  mkdir -p "$(dirname "$LATENCY_PID_FILE")"
  (
    sleep_pid=""
    trap 'if [[ -n "$sleep_pid" ]]; then kill "$sleep_pid" 2>/dev/null || true; fi; exit 0' INT TERM
    while true; do
      sleep 600 &
      sleep_pid="$!"
      wait "$sleep_pid" || exit 0
      sleep_pid=""
      post_fault "$target_url" "$payload" >/dev/null 2>&1 || true
    done
  ) >/dev/null 2>&1 </dev/null &
  local bg_pid="$!"
  echo "$bg_pid" > "$LATENCY_PID_FILE"
  printf '[INFO] catalog-slow refresh loop running in background (PID %s, refreshes ttl_s=900 every 10m).\n' "$bg_pid"
}

start_traffic_auto_resume_timer() {
  local hold_s=1200
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] Start %ss auto-resume timer for traffic-gen (pidfile=%s)\n' "$hold_s" "$TRAFFIC_PID_FILE"
    return 0
  fi
  mkdir -p "$(dirname "$TRAFFIC_PID_FILE")"
  (
    sleep_pid=""
    trap 'if [[ -n "$sleep_pid" ]]; then kill "$sleep_pid" 2>/dev/null || true; fi; exit 0' INT TERM
    sleep "$hold_s" &
    sleep_pid="$!"
    wait "$sleep_pid" || exit 0
    sleep_pid=""
    sudo docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml start traffic-gen >/dev/null 2>&1 || true
    rm -f "$TRAFFIC_PID_FILE"
  ) >/dev/null 2>&1 </dev/null &
  local bg_pid="$!"
  echo "$bg_pid" > "$TRAFFIC_PID_FILE"
  printf '[INFO] traffic-gen auto-resume timer set for 20 minutes (PID %s; call '\''./demo.sh traffic-drop stop'\'' to restore earlier).\n' "$bg_pid"
}

# psql into the VM1 postgres container. Postgres asks for a password even on the local
# socket (--auth-local=scram-sha-256): it is taken from the container's own environment,
# never from the host command line; -w and PGCONNECT_TIMEOUT make it fail fast instead of
# prompting. SQL comes on stdin. Extra psql flags go in "$@".
# L13: right after `start postgres` the socket is not there yet ("No such file or
# directory"); wait up to 60 s for pg_isready before any SQL.
moni_pg_wait() {
  local i
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] wait pg_isready (up to 60 s)\n' >&2
    return 0
  fi
  for i in $(seq 60); do
    sudo docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
      sh -c 'pg_isready -q -U "$POSTGRES_USER" -d "$POSTGRES_DB"' >/dev/null 2>&1 && return 0
    sleep 1
  done
  echo "[WARNING] PostgreSQL trên VM1 chưa sẵn sàng sau 60 giây." >&2
  return 1
}

moni_psql() {
  local sql
  sql="$(cat)"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    moni_pg_wait
    printf '[DRY-RUN][LOCAL] psql <<< %s\n' "$sql" >&2
    return 0
  fi
  moni_pg_wait || return 1
  sudo docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T -e PGCONNECT_TIMEOUT=5 postgres \
    sh -c 'PGPASSWORD="$POSTGRES_PASSWORD" exec psql -w -U "$POSTGRES_USER" -d "$POSTGRES_DB" -v ON_ERROR_STOP=1 "$@"' sh "$@" <<< "$sql"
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
    print(f" - [{a.get('state')}] {name} host={a['labels'].get('host','-')} service={a['labels'].get('service','-')} type={a['labels'].get('type','-')}")
if shown == 0:
    print(" (none)")
PY
  echo "=== Recent Incidents in Engine PostgreSQL ==="
  moni_psql <<< "SELECT id, status, severity, root_cause, t0, resolved_at FROM incidents ORDER BY id DESC LIMIT 8;" || true
}

do_reset() {
  echo "Resetting all fault injections and restoring normal Hybrid Shoe Shop lab state..."
  stop_pidfile "$LATENCY_PID_FILE" "catalog-slow refresh loop"
  stop_pidfile "$TRAFFIC_PID_FILE" "traffic-drop auto-resume timer"
  clear_fault "${ADMIN_URL:-$CATALOG_ADMIN_URL}" || true
  clear_fault "${ADMIN_URL:-$ORDER_ADMIN_URL}" || true
  clear_fault "${ADMIN_URL:-$PAYMENT_ADMIN_URL}" || true
  run_vm2 "pkill -f moni_wan_slow_guard 2>/dev/null || true; sudo tc qdisc del dev tailscale0 root 2>/dev/null || true"
  run_vm2 "pkill -f cpu-load.sh 2>/dev/null || true; pkill -f moni_cpu_duty_worker 2>/dev/null || true"
  run_vm2 "if [ -d /mnt/moni-disktest ]; then sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh clean || true; fi"
  run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres cadvisor node-exporter postgres-exporter >/dev/null 2>&1 || true"
  if [[ -n "${GPU_FAULT_TOKEN:-}" || "$DRY_RUN" -eq 1 ]]; then gpu_fault clear stop || true; fi
  if [[ -n "$EC2_SSH" ]]; then
    run_ec2 "pkill -f moni_vpn_cut_guard 2>/dev/null || true; sudo tailscale up >/dev/null 2>&1 || true; cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start node-exporter catalog-api order-api payment-mock >/dev/null 2>&1 || true; sudo systemctl start caddy 2>/dev/null || true"
  fi
  run_local "if command -v tailscale >/dev/null 2>&1; then sudo tailscale up >/dev/null 2>&1 || true; fi"
  run_local "if [ -f deploy/vm1-monitoring/compose.yaml ]; then sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start postgres webhook alertmanager prometheus traffic-gen >/dev/null 2>&1 || true; fi"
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

# E1: record the trial window so incidents_labeled can tell test incidents from real ones.
# eval_benchmark.py writes its own windows and sets MONI_SKIP_TEST_WINDOW=1.
record_test_window() {
  local action="$1"
  [[ "${MONI_SKIP_TEST_WINDOW:-0}" == "1" ]] && return 0
  [[ "$CMD" =~ ^[A-Za-z0-9_-]+$ ]] || return 0
  # Only known scenarios (a case label in this file) get a window.
  grep -Eq "^  ([A-Za-z0-9_-]+\|)*${CMD}(\|[A-Za-z0-9_-]+)*\)$" "${BASH_SOURCE[0]}" || return 0
  local sql
  if [[ "$action" == "start" ]]; then
    sql="INSERT INTO test_windows (run_id, scenario, trial, started_at) VALUES ('demo-$(date -u +%Y%m%dT%H%M%SZ)', '${CMD}', NULL, now())"
  else
    sql="UPDATE test_windows SET ended_at = now() WHERE id = (SELECT id FROM test_windows WHERE scenario = '${CMD}' AND run_id LIKE 'demo-%' AND ended_at IS NULL ORDER BY started_at DESC LIMIT 1)"
  fi
  moni_psql -qAt <<< "$sql" >/dev/null \
    || echo "[WARNING] Không ghi được test_windows (${action}); sự cố của lần thử này sẽ bị tính là thật." >&2
}

if [[ "$ACTION" != "start" && "$ACTION" != "stop" ]]; then
  echo "[ERROR] Scenario action must be 'start' or 'stop' (got '${ACTION}')" >&2
  exit 2
fi

[[ "$ACTION" == "start" ]] && record_test_window start

case "$CMD" in
  vpn-cut|vpn_tunnel_cut)
    if [[ "$ACTION" == "start" ]]; then
      hold_s="${VPN_CUT_SECONDS:-180}"
      run_ec2 "nohup bash -c 'exec -a moni_vpn_cut_guard bash -c \"trap \\\"sudo tailscale up >/dev/null 2>&1 || true\\\" EXIT INT TERM; sudo tailscale down; sleep ${hold_s}; sudo tailscale up\"' >/dev/null 2>&1 </dev/null &"
      print_eta "VpnTunnelDown (1 thẻ duy nhất — gốc: vpn-tunnel, IMPACTED: catalog-api, order-api; payment-mock (probe public) vẫn UP; tự nối lại sau ${hold_s}s tránh khoá SSH) dự kiến bật sau 60–75 giây."
    else
      run_ec2 "pkill -f moni_vpn_cut_guard 2>/dev/null || true; sudo tailscale up"
    fi
    ;;

  wan-slow|wan_slow|wan_latency_anomaly)
    if [[ "$ACTION" == "start" ]]; then
      WAN_SLOW_ARMED=1
      run_vm2 "sudo tc qdisc del dev tailscale0 root 2>/dev/null || true && sudo tc qdisc add dev tailscale0 root netem delay 300ms && nohup bash -c 'exec -a moni_wan_slow_guard bash -c \"trap \\\"sudo tc qdisc del dev tailscale0 root 2>/dev/null || true\\\" EXIT INT TERM; sleep 1200\"' >/dev/null 2>&1 </dev/null &"
      print_eta "HttpLatencyAnomaly do WAN chậm 300ms trên tailscale0 (1 thẻ duy nhất — gốc: anomaly:catalog-api gom order-api qua ENG-01; trap tự xoá qdisc sau 20 phút) dự kiến bật sau 14–15 phút."
    else
      run_vm2 "pkill -f moni_wan_slow_guard 2>/dev/null || true; sudo tc qdisc del dev tailscale0 root 2>/dev/null || true"
      WAN_SLOW_ARMED=0
    fi
    ;;

  db-down|db_outage)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop postgres"
      print_eta "WorkloadDatabaseDown & ServiceHttpDown (1 thẻ duy nhất — gốc: workload-db, IMPACTED: catalog-api, order-api) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres"
    fi
    ;;

  payment-fault|payment_fault|slo-5xx|slo_5xx_burn)
    target_admin="${ADMIN_URL:-$PAYMENT_ADMIN_URL}"
    if [[ "$ACTION" == "start" ]]; then
      post_fault "$target_admin" '{"error_rate": 0.40, "ttl_s": 600}'
      print_eta "ServiceSloFastBurn trên payment-mock kéo order-api (1 thẻ duy nhất qua ENG-01 — gốc: anomaly:payment-mock; catalog-api vẫn khoẻ) dự kiến bật sau khoảng 2.5–5.5 phút."
    else
      clear_fault "$target_admin"
    fi
    ;;

  catalog-slow|catalog_slow|latency-high|http_latency_anomaly)
    target_admin="${ADMIN_URL:-$CATALOG_ADMIN_URL}"
    if [[ "$ACTION" == "start" ]]; then
      stop_pidfile "$LATENCY_PID_FILE" "catalog-slow refresh loop"
      post_fault "$target_admin" '{"latency_ms": 650, "ttl_s": 900}'
      start_latency_refresh_loop "$target_admin"
      print_eta "HttpLatencyAnomaly trên catalog-api kéo order-api (1 thẻ duy nhất qua ENG-01 — gốc: anomaly:catalog-api; tự gửi lại ttl_s=900 mỗi 10 phút) dự kiến bật sau khoảng 14–15 phút."
    else
      stop_pidfile "$LATENCY_PID_FILE" "catalog-slow refresh loop"
      clear_fault "$target_admin"
    fi
    ;;

  payment-down|payment_outage|app-down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml stop payment-mock"
      print_eta "ServiceHttpDown (1 thẻ duy nhất — gốc: payment-mock, IMPACTED: order-api; catalog-api vẫn phục vụ bình thường) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start payment-mock"
    fi
    ;;

  cpu-high|host_high_cpu)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && nohup bash deploy/vm2-workload/chaos/cpu-load.sh -d 360 >/dev/null 2>&1 &"
      print_eta "HostHighCpu dự kiến bật sau khoảng 4.5–5 phút (cửa sổ rate[2m] vượt 85% + for: 3m; tải CPU 100% duy trì 6 phút)."
    else
      run_vm2 "pkill -f cpu-load.sh 2>/dev/null || true; pkill -f moni_cpu_duty_worker 2>/dev/null || true"
    fi
    ;;

  cpu-anomaly|cpu_usage_anomaly)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && nohup bash deploy/vm2-workload/chaos/cpu-load.sh -p 50 -d 1200 >/dev/null 2>&1 &"
      print_eta "CpuUsageAnomaly dự kiến bật sau khoảng 14–15 phút (tải vừa ~55–60% giữ HostHighCpu >85% im lặng trong khi z-score báo; duy trì 20 phút; cần >= 3 giờ dữ liệu nền)."
    else
      run_vm2 "pkill -f cpu-load.sh 2>/dev/null || true; pkill -f moni_cpu_duty_worker 2>/dev/null || true"
    fi
    ;;

  disk-full|disk_almost_full)
    if [[ "$ACTION" == "start" ]]; then
      # L5: the narrow sudoers rule on VM2 names the absolute path; ~ is expanded by VM2's shell.
      # L6: an image left unmounted (VM2 rebooted mid-trial) blocks setup: tear it down first.
      run_vm2 "if [ -e /var/lib/moni-disktest/disk.img ] && ! mountpoint -q /mnt/moni-disktest; then sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh teardown; fi; sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh setup && sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh fill 95"
      print_eta "FilesystemAlmostFull dự kiến bật sau khoảng 2–2.5 phút (for: 2m trên loopback /mnt/moni-disktest)."
    else
      run_vm2 "sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh clean"
    fi
    ;;

  traffic-drop|http_traffic_anomaly)
    if [[ "$ACTION" == "start" ]]; then
      stop_pidfile "$TRAFFIC_PID_FILE" "traffic-drop auto-resume timer"
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml stop traffic-gen"
      start_traffic_auto_resume_timer
      print_eta "HttpTrafficAnomaly dự kiến bật sau khoảng 14–15 phút (rate5m + avg5m sụt >50% + for: 10m; dừng traffic-gen khoảng 20 phút; cần >= 3 giờ dữ liệu nền)."
    else
      stop_pidfile "$TRAFFIC_PID_FILE" "traffic-drop auto-resume timer"
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start traffic-gen"
    fi
    ;;

  exporter-down)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop cadvisor"
      print_eta "ExporterDown (trạng thái UNKNOWN, không báo DOWN giả) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start cadvisor"
    fi
    ;;

  vpn-and-cloud-down|vpn_cut_with_cloud_down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml stop catalog-api order-api payment-mock"
      run_local "sudo tailscale down"
      print_eta "VpnTunnelDown + ServiceHttpDown public (2 gốc: vpn-tunnel & cloud-workload) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_local "sudo tailscale up"
      run_ec2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start catalog-api order-api payment-mock"
    fi
    ;;

  caddy-down|caddy_down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "sudo systemctl stop caddy"
      print_eta "ServiceHttpDown (path=public: /healthz và /{role}/*) dự kiến bật sau khoảng 60–75 giây (for: 1m). Kỳ vọng 1 thẻ gốc cloud-ingress, IMPACTED public-catalog, public-order, public-payment."
    else
      run_ec2 "sudo systemctl start caddy"
    fi
    ;;

  engine-down)
    if [[ "$ACTION" == "start" ]]; then
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml stop webhook"
      print_eta "EngineDown (đi thẳng Telegram qua Alertmanager) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start webhook"
    fi
    ;;

  engine-db-down)
    if [[ "$ACTION" == "start" ]]; then
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml stop postgres"
      print_eta "EngineFailOpenRelay (khi có cảnh báo khác đang nổ và moni_engine_ready=0) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_local "sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start postgres"
    fi
    ;;

  gpu-overheat|gpu_overheat)
    if [[ "$ACTION" == "start" ]]; then
      gpu_fault fan start
      print_eta "GpuOverheat (thẻ bất thường tại gpu-0) dự kiến bật sau khoảng 5–6 phút: nhiệt leo dần qua 85 °C trong 3–4 phút rồi for: 2m."
    else
      gpu_fault fan stop
    fi
    ;;

  gpu-ecc|gpu_ecc)
    if [[ "$ACTION" == "start" ]]; then
      gpu_fault ecc start
      print_eta "GpuEccDoubleBit (thẻ bất thường tại gpu-0, critical) dự kiến bật sau khoảng 15–30 giây (for: 0m)."
    else
      gpu_fault ecc stop
    fi
    ;;

  gpu-lost|gpu_lost)
    if [[ "$ACTION" == "start" ]]; then
      gpu_fault lost start
      print_eta "GpuLost (1 thẻ, gốc: gpu-0, không có IMPACTED) dự kiến bật sau khoảng 2–2,5 phút: XID 79 trong 60 giây, series biến mất, rồi for: 1m."
    else
      gpu_fault lost stop
    fi
    ;;

  *)
    echo "[ERROR] Unknown scenario: ${CMD}" >&2
    usage >&2
    exit 2
    ;;
esac

[[ "$ACTION" == "stop" ]] && record_test_window stop
exit 0
