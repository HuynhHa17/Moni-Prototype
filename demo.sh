#!/usr/bin/env bash
# Unified fault-injection, preflight, status, and reset CLI for Moni-Prototype (OPS-01, SEC-08).
# Used interactively during demos and smoke tests, and by scripts that drive several scenarios.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

DRY_RUN=0
VM2_SSH="${VM2_SSH:-}"
EC2_SSH="${EC2_SSH:-}"
PROM_URL="${PROM_URL:-http://127.0.0.1:9090}"
ENV_FILE=".env"

usage() {
  cat <<'EOF'
Usage:
  ./demo.sh [options] preflight
  ./demo.sh [options] status
  ./demo.sh [options] reset
  ./demo.sh [options] ack <incident_id> [actor]
  ./demo.sh [options] close <incident_id> [rca_note]
  ./demo.sh [options] scale-check [host_count]
  ./demo.sh [options] <scenario> [start|stop]

Options:
  --dry-run              Print commands without executing any mutation
  --vm2-ssh <user@host>  Execute VM2 actions over SSH (omit when running directly on VM2)
  --ec2-ssh <user@host>  Execute EC2 actions over SSH (omit when running directly on EC2)
  --prom-url <url>       Prometheus base URL on VM1 (default: http://127.0.0.1:9090)
  --env-file <path>      Environment file (default: .env)
  -h, --help             Show this help message

Lab scenarios (aliases in parentheses):
  vpn-cut             (vpn_tunnel_cut)           Cut Tailscale on EC2 (1 card: root=vpn-tunnel; EC2 node-exporter UNKNOWN, /healthz UP)
  db-down             (db_outage)                Stop PostgreSQL on VM2 (1 card: root=workload-db)
  cpu-high            (host_high_cpu)            Sustained CPU > 85% on VM2 for 6 minutes (~4.5-5m to fire)
  cpu-anomaly         (cpu_usage_anomaly)        Moderate CPU ~55-60% (< 85% static) for 20 minutes (~14-15m to fire)
  disk-full           (disk_almost_full)         Fill isolated 256 MiB loopback /mnt/moni-disktest to 95%
  disk-full-slow      (disk_slow_fill)           Gradually fill /mnt/moni-disktest to 95% over 15 minutes (gradual disk exhaustion)
  exporter-down                                  Stop cAdvisor on VM2 (verifies UNKNOWN vs DOWN)
  caddy-down          (caddy_down)               Stop public Caddy on EC2 (1 card: root=cloud-ingress)
  engine-down                                    Stop Engine webhook on VM1 (triggers EngineFailOpenRelay)
  engine-db-down                                 Stop Engine PostgreSQL on VM1 (moni_engine_ready=0 -> Fail-Open)
  gpu-overheat        (gpu_overheat)             gpu-sim fan fault on GPU 0: temperature climbs past 85 degC (1 anomaly card at gpu-0)
  gpu-ecc             (gpu_ecc)                  gpu-sim double-bit ECC error on GPU 0, XID 48 (1 anomaly card at gpu-0)
  gpu-lost            (gpu_lost)                 gpu-sim GPU 0 falls off the bus: XID 79, then its series vanish (1 card: root=gpu-0)
  mem-high            (host_high_memory)         Hold VM2 RAM until ~94% used for 5 minutes (1 anomaly card HostHighMemory)
  mem-leak            (host_memory_leak)         Gradually ramp VM2 RAM to ~94% over 8 minutes (gradual RAM leak -> HostHighMemory)
  db-degrade          (db_multimodal_degrade)    PostgreSQL SQL error logs + moderate RAM on VM2 before brief outage (Isolation Forest + Loki -> E3 precursor)
  container-oom       (container_oom)            Hold ~82% of postgres mem_limit, then overflow it (ContainerHighMemory, then HostOomKill)
  net-loss            (network_loss)             25% packet loss on VM2 for 5 minutes, undoes itself (1 anomaly card HostNetworkDegraded)
  icmp-drop           (icmp_drop)                VM2 drops only ping from VM1 (exporters still scraped): 1 'mất quan sát' card, not an outage
  vm2-net-cut         (vm2_net_cut)              VM2 dark to VM1 except SSH (ICMP + every TCP port, Docker ports too): root workload-vm2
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
EXTRA_ARG="${3:-}"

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

print_eta() {
  printf '[ETA] %s\n' "$1"
}

run_local() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] %s\n' "$*"
    return 0
  fi
  bash -c "$*"
}

# L64 (lab 18/12 21:10): with no VM2_SSH / EC2_SSH a scenario runs on the local machine,
# which is right on VM2 or EC2 themselves. On VM1 (its moni-monitoring stack is running)
# that silently ran `sudo tailscale down` on VM1: refuse instead, and close the test window.
on_vm1() {
  [[ -n "$(docker ps -q --filter label=com.docker.compose.project=moni-monitoring 2>/dev/null)" ]]
}

refuse_local_on_vm1() {
  local var="$1" target="$2"
  if on_vm1; then
    echo "[ERROR] Đang chạy trên VM1 mà chưa đặt ${var}: kịch bản ${CMD} sẽ chạy nhầm trên VM1 thay vì ${target}." >&2
    echo "        Chạy lại với ${var}=<alias ssh> (vd. ${var}=${target} ./demo.sh ${CMD} ${ACTION}) hoặc --${target}-ssh <alias>." >&2
    [[ "${ACTION:-}" == "start" ]] && record_test_window stop
    exit 2
  fi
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
    refuse_local_on_vm1 VM2_SSH vm2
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
    refuse_local_on_vm1 EC2_SSH ec2
    run_local "$script"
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

# psql into the VM1 postgres container. Postgres asks for a password even on the local
# socket (--auth-local=scram-sha-256): it is taken from the container's own environment,
# never from the host command line; -w and PGCONNECT_TIMEOUT make it fail fast instead of
# prompting. SQL comes on stdin. Extra psql flags go in "$@".
# L13: right after `start postgres` the socket is not there yet ("No such file or
# directory"); wait up to 60 s for pg_isready before any SQL.
# Use docker directly when the caller already has Docker socket access (e.g. moni in the
# docker group during unattended nohup/setsid runs on VM1, where sudo would open /dev/tty
# and freeze the background job with SIGTTIN); fall back to sudo otherwise.
vm1_docker() {
  if docker ps >/dev/null 2>&1; then
    docker "$@"
  else
    sudo docker "$@"
  fi
}

moni_pg_wait() {
  local i
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN][LOCAL] wait pg_isready (up to 60 s)\n' >&2
    return 0
  fi
  for i in $(seq 60); do
    vm1_docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T postgres \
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
  vm1_docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T -e PGCONNECT_TIMEOUT=5 postgres \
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
  vm1_docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T webhook \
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
  moni_psql <<< "SELECT id, status, noc_stage, severity, root_cause, COALESCE(op_closed_by, acked_by, '-') AS operator, t0 FROM incidents_labeled ORDER BY id DESC LIMIT 8;" || true
}

do_noc_action() {
  local act="$1" inc_id="$2" third="$3"
  if [[ -z "$inc_id" || ! "$inc_id" =~ ^[0-9]+$ ]]; then
    echo "[ERROR] Cần truyền số thứ tự sự cố hợp lệ (vd: ./demo.sh ${act} 12)" >&2
    exit 2
  fi
  local actor="${NOC_ACTOR:-${USER:-operator}}"
  local note=""
  if [[ "$act" == "ack" && -n "$third" ]]; then
    actor="$third"
  elif [[ "$act" == "close" && -n "$third" ]]; then
    note="$third"
  fi
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] POST /incidents/action action=%s incident_id=%s actor=%s note=%s\n' "$act" "$inc_id" "$actor" "$note"
    return 0
  fi
  vm1_docker compose --env-file "$ENV_FILE" -f deploy/vm1-monitoring/compose.yaml exec -T webhook \
    python - "$inc_id" "$act" "$actor" "$note" <<'PY'
import json, sys, urllib.error, urllib.request
inc_id, act, actor, note = int(sys.argv[1]), sys.argv[2], sys.argv[3], sys.argv[4]
req = urllib.request.Request(
    "http://127.0.0.1:8080/incidents/action",
    data=json.dumps({"incident_id": inc_id, "action": act, "actor": actor, "note": note}).encode("utf-8"),
    method="POST",
    headers={"Content-Type": "application/json"},
)
try:
    with urllib.request.urlopen(req, timeout=5) as r:
        print(r.read().decode("utf-8"))
except urllib.error.HTTPError as e:
    print(e.read().decode("utf-8"), file=sys.stderr)
    sys.exit(1)
PY
}

do_scale_check() {
  local n="${1:-500}"
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] python3 src/tools/discover_inventory.py --benchmark-scale %s\n' "$n"
    return 0
  fi
  python3 src/tools/discover_inventory.py --benchmark-scale "$n"
}

do_reset() {
  echo "Resetting all fault injections and restoring normal lab state..."
  run_vm2 "pkill -f '[c]pu-load.sh' 2>/dev/null || true; pkill -f '[m]oni_cpu_duty_worker' 2>/dev/null || true; pkill -f '[m]em-hog.py' 2>/dev/null || true; pkill -f '[d]b-degrade.sh' 2>/dev/null || true"
  run_vm2 "if [ -d /mnt/moni-disktest ]; then sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh clean || true; fi"
  run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres cadvisor node-exporter postgres-exporter >/dev/null 2>&1 || true"
  if [[ -n "${GPU_FAULT_TOKEN:-}" || "$DRY_RUN" -eq 1 ]]; then gpu_fault clear stop || true; fi
  if [[ -n "$EC2_SSH" ]]; then
    run_ec2 "pkill -f '[m]oni_vpn_cut_guard' 2>/dev/null || true; sudo tailscale up >/dev/null 2>&1 || true; cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/ec2-cloud/compose.yaml start node-exporter >/dev/null 2>&1 || true; sudo systemctl start caddy 2>/dev/null || true"
  fi
  run_local "if command -v tailscale >/dev/null 2>&1; then sudo tailscale up >/dev/null 2>&1 || true; fi"
  run_local "if [ -f deploy/vm1-monitoring/compose.yaml ]; then sudo docker compose --env-file '$ENV_FILE' -f deploy/vm1-monitoring/compose.yaml start postgres webhook alertmanager prometheus moni-ml >/dev/null 2>&1 || true; fi"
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
  ack|close)
    do_noc_action "$CMD" "${2:-}" "$EXTRA_ARG"
    exit 0
    ;;
  scale-check)
    do_scale_check "${2:-500}"
    exit 0
    ;;
esac

# E1: record the trial window so incidents_labeled can tell test incidents from real ones.
# A caller that writes its own windows sets MONI_SKIP_TEST_WINDOW=1.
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
      print_eta "VpnTunnelDown (1 thẻ duy nhất — gốc: vpn-tunnel; node-exporter EC2 UNKNOWN, /healthz public vẫn UP; tự nối lại sau ${hold_s}s tránh khoá SSH) dự kiến bật sau 60–75 giây."
    else
      # L29: SSH to EC2 rides the Tailscale tunnel this scenario cut. Until the guard re-ups it
      # (VPN_CUT_SECONDS), ssh fails with 255; keep trying past the guard instead of failing.
      tries="${VPN_STOP_TRIES:-15}"; pause="${VPN_STOP_RETRY_SLEEP:-20}"
      for ((i = 1; i <= tries; i++)); do
        if run_ec2 "pkill -f '[m]oni_vpn_cut_guard' 2>/dev/null || true; sudo tailscale up"; then
          break
        fi
        if (( i == tries )); then
          echo "[ERROR] vpn-cut stop: vẫn không SSH được tới EC2 sau ${tries} lần thử; kiểm tailscale trên EC2 bằng tay" >&2
          exit 1
        fi
        echo "[WAIT] EC2 chưa SSH được (đường Tailscale đang cắt), thử lại sau ${pause}s (${i}/${tries})" >&2
        sleep "$pause"
      done
    fi
    ;;

  db-down|db_outage)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml stop postgres"
      print_eta "WorkloadDatabaseDown (1 thẻ duy nhất — gốc: workload-db) dự kiến bật sau khoảng 60–75 giây (for: 1m)."
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres"
    fi
    ;;

  cpu-high|host_high_cpu)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && { nohup bash deploy/vm2-workload/chaos/cpu-load.sh -d 360 >/dev/null 2>&1 </dev/null & }"
      print_eta "HostHighCpu dự kiến bật sau khoảng 4.5–5 phút (cửa sổ rate[2m] vượt 85% + for: 3m; tải CPU 100% duy trì 6 phút)."
    else
      run_vm2 "pkill -f '[c]pu-load.sh' 2>/dev/null || true; pkill -f '[m]oni_cpu_duty_worker' 2>/dev/null || true"
    fi
    ;;

  cpu-anomaly|cpu_usage_anomaly)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && { nohup bash deploy/vm2-workload/chaos/cpu-load.sh -p 50 -d 1200 >/dev/null 2>&1 </dev/null & }"
      print_eta "CpuUsageAnomaly dự kiến bật sau khoảng 14–15 phút (tải vừa ~55–60% giữ HostHighCpu >85% im lặng trong khi z-score báo; duy trì 20 phút; cần >= 3 giờ dữ liệu nền)."
    else
      run_vm2 "pkill -f '[c]pu-load.sh' 2>/dev/null || true; pkill -f '[m]oni_cpu_duty_worker' 2>/dev/null || true"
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

  disk-full-slow|disk_slow_fill)
    if [[ "$ACTION" == "start" ]]; then
      dur_s="${DISK_SLOW_SECONDS:-900}"
      run_vm2 "if [ -e /var/lib/moni-disktest/disk.img ] && ! mountpoint -q /mnt/moni-disktest; then sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh teardown; fi; sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh setup && sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh clean && { nohup sh -c 'sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh fill-slow 95 ${dur_s} 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos' >/dev/null 2>&1 </dev/null & }"
      print_eta "Đĩa loopback /mnt/moni-disktest tăng tuyến tính lên 95% trong ${dur_s}s; FilesystemFastFill (predict_linear) và FilesystemAlmostFull (>90%, for: 2m) dự kiến bật khi chạm ngưỡng."
    else
      run_vm2 "sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/disktest.sh clean"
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

  caddy-down|caddy_down)
    if [[ "$ACTION" == "start" ]]; then
      run_ec2 "sudo systemctl stop caddy"
      print_eta "ServiceHttpDown (path=public: /healthz) dự kiến bật sau khoảng 60–75 giây (for: 1m). Kỳ vọng 1 thẻ gốc cloud-ingress."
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

  mem-high|host_high_memory)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && { nohup sh -c 'python3 deploy/vm2-workload/chaos/mem-hog.py -d 480 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos' >/dev/null 2>&1 </dev/null & }"
      print_eta "HostHighMemory (thẻ bất thường tại workload-vm2) dự kiến bật sau khoảng 3–3,5 phút (RAM dùng ~94% > 90%, for: 3m); tự trả RAM sau 8 phút."
    else
      run_vm2 "pkill -f '[m]em-hog.py' 2>/dev/null || true"
    fi
    ;;

  mem-leak|host_memory_leak)
    if [[ "$ACTION" == "start" ]]; then
      ramp_s="${MEM_RAMP_SECONDS:-480}"
      hold_total_s=$(( ramp_s + 240 ))
      run_vm2 "cd ~/Moni-Prototype && { nohup sh -c 'python3 deploy/vm2-workload/chaos/mem-hog.py -r ${ramp_s} -d ${hold_total_s} 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos' >/dev/null 2>&1 </dev/null & }"
      print_eta "RAM trên workload-vm2 rò rỉ tăng dần tới ~94% trong ${ramp_s}s; HostHighMemory (>90%, for: 3m) bật quanh phút thứ 10–11; tự giải phóng RAM sau ${hold_total_s}s."
    else
      run_vm2 "pkill -f '[m]em-hog.py' 2>/dev/null || true"
    fi
    ;;

  db-degrade|db_multimodal_degrade)
    if [[ "$ACTION" == "start" ]]; then
      deg_s="${DB_DEGRADE_SECONDS:-210}"
      out_s="${DB_OUTAGE_SECONDS:-75}"
      run_vm2 "cd ~/Moni-Prototype && { nohup sh -c 'bash deploy/vm2-workload/chaos/db-degrade.sh ${deg_s} ${out_s} 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos' >/dev/null 2>&1 </dev/null & }"
      print_eta "ServiceMultimodalAnomaly@workload-db (Isolation Forest: Loki ERROR logs + RAM) dự kiến báo sớm sau ~90–105s; tới ${deg_s}s PostgreSQL dừng ${out_s}s để kiểm chứng WorkloadDatabaseDown + Dấu hiệu từ trước (E3), rồi tự bật lại."
    else
      run_vm2 "pkill -f '[d]b-degrade.sh' 2>/dev/null || true; cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml start postgres >/dev/null 2>&1 || true"
    fi
    ;;

  container-oom|container_oom)
    if [[ "$ACTION" == "start" ]]; then
      run_vm2 "cd ~/Moni-Prototype && { nohup sh -c 'sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T postgres sh -s < deploy/vm2-workload/chaos/container-oom.sh 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos' >/dev/null 2>&1 </dev/null & }"
      print_eta "ContainerHighMemory@workload-vm2/postgres dự kiến bật sau khoảng 2–2,5 phút (giữ ~82% mem_limit, for: 2m); khoảng 3,5 phút thì kernel giết tiến trình chiếm RAM và HostOomKill bật ngay. PostgreSQL vẫn chạy."
    else
      run_vm2 "cd ~/Moni-Prototype && sudo docker compose --env-file .env -f deploy/vm2-workload/compose.yaml exec -T postgres sh -c \"pkill -f '[s]h -s'; pkill -x sleep; pkill -x dd\" 2>/dev/null || true"
    fi
    ;;

  net-loss|network_loss)
    # L23: every `pkill -f` pattern starts with a [x] class so it cannot match the shell that runs it.
    # tc is in VM2's narrow sudoers rule. The guard undoes the loss after hold_s even if nobody
    # runs stop (25% loss still lets SSH through, but nobody should have to rely on that).
    if [[ "$ACTION" == "start" ]]; then
      hold_s="${NET_LOSS_SECONDS:-420}"
      run_vm2 "IF=\$(ip route show default | awk '{print \$5; exit}'); sudo tc qdisc replace dev \$IF root netem loss 25% && echo \"net-loss: 25% loss on \$IF for ${hold_s}s\" 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos && { nohup bash -c \"exec -a moni_net_loss_guard bash -c 'sleep ${hold_s}; sudo tc qdisc del dev \$IF root netem && echo net-loss: removed 2>&1 | tee -a ~/moni-chaos.log | systemd-cat -t moni-chaos'\" >/dev/null 2>&1 </dev/null & }"
      print_eta "HostNetworkDegraded (thẻ bất thường tại workload-vm2) dự kiến bật sau khoảng 3–5 phút (ICMP thành công ~75% < 90% và trạng thái ping lật ít nhất 3 lần trong 5 phút, rồi for: 2m); tự gỡ mất gói sau ${hold_s}s."
    else
      run_vm2 "pkill -f '[m]oni_net_loss_guard' 2>/dev/null || true; IF=\$(ip route show default | awk '{print \$5; exit}'); sudo tc qdisc del dev \$IF root netem 2>/dev/null || true"
    fi
    ;;

  icmp-drop|icmp_drop|vm2-net-cut|vm2_net_cut)
    # L36: chaos/netcut.sh keeps its rules in its own iptables chains, always lets tcp/22
    # through and removes itself after hold_s. VM2's narrow sudoers rule names it by path.
    if [[ "$CMD" == icmp-drop || "$CMD" == icmp_drop ]]; then
      mode=icmp; hold_s="${ICMP_DROP_SECONDS:-300}"
    else
      mode=full; hold_s="${VM2_NET_CUT_SECONDS:-240}"
    fi
    if [[ "$ACTION" == "start" ]]; then
      vm1_ips="${MONI_VM1_IPS:-$(hostname -I 2>/dev/null | tr ' ' '\n' | grep -E '^[0-9.]+$' | grep -Ev '^(127\.|172\.(1[6-9]|2[0-9]|3[01])\.)' | tr '\n' ' ')}"
      if [[ -z "${vm1_ips// /}" ]]; then
        echo "[ERROR] Không tìm được IP của VM1 (đặt MONI_VM1_IPS=\"<ip LAN> <ip Tailscale>\")." >&2
        exit 1
      fi
      run_vm2 "sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/netcut.sh ${mode} start ${hold_s} ${vm1_ips}"
      if [[ "$mode" == icmp ]]; then
        print_eta "HostDown (ICMP) dự kiến bật sau khoảng 60–75 giây; node-exporter, cAdvisor, postgres-exporter vẫn sống nên Engine ra thẻ 'mất quan sát' tại workload-vm2, không phải sự cố; tự gỡ sau ${hold_s}s."
      else
        print_eta "HostDown và ExporterDown các job VM2 dự kiến bật sau khoảng 60–75 giây; Engine nâng workload-vm2 lên DOWN (mọi đường chết); tự gỡ sau ${hold_s}s, SSH vẫn vào được."
      fi
    else
      run_vm2 "sudo bash ~/Moni-Prototype/deploy/vm2-workload/chaos/netcut.sh stop"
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
