#!/usr/bin/env bash
# Idempotent preflight & bootstrap runner for Moni-Prototype across VM1, VM2, and EC2.
# Safe to run repeatedly: never runs `down -v`, validates placeholders, bind IPs,
# and Alertmanager shared secret files before applying Docker Compose changes.

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR"

ROLE=""
WITH_SIM=0
CHECK_ONLY=0
DRY_RUN=0
SKIP_IP_CHECK=0
ENV_FILE=".env"
INVENTORY_FILE="inventory.yml"

usage() {
  cat <<'EOF'
Usage: ./bootstrap.sh --role <vm1|vm2|ec2> [options]

Options:
  --role <vm1|vm2|ec2>   Target machine role to validate and bootstrap (required)
  --sim                  Also enable Simulated Data Center profile (--profile sim)
  --check-only           Run all preflight validations without starting containers
  --dry-run              Print commands that would run without mutating host state
  --skip-ip-check        Skip verifying that bind IPs exist on local network interfaces
  --env-file <path>      Path to .env file (default: .env)
  --inventory <path>     Path to inventory.yml on VM1 (default: inventory.yml)
  -h, --help             Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --role)
      ROLE="${2:-}"
      shift 2
      ;;
    --sim)
      WITH_SIM=1
      shift
      ;;
    --check-only)
      CHECK_ONLY=1
      shift
      ;;
    --dry-run)
      DRY_RUN=1
      SKIP_IP_CHECK=1
      shift
      ;;
    --skip-ip-check)
      SKIP_IP_CHECK=1
      shift
      ;;
    --env-file)
      ENV_FILE="${2:-}"
      shift 2
      ;;
    --inventory)
      INVENTORY_FILE="${2:-}"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "[ERROR] Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if [[ "$ROLE" != "vm1" && "$ROLE" != "vm2" && "$ROLE" != "ec2" ]]; then
  echo "[ERROR] --role must be one of: vm1, vm2, ec2" >&2
  usage >&2
  exit 2
fi

run_cmd() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] '
    printf '%q ' "$@"
    printf '\n'
    return 0
  fi
  "$@"
}

sudo_prefix() {
  if [[ "$(id -u)" -eq 0 ]]; then
    "$@"
  else
    sudo "$@"
  fi
}

run_sudo() {
  if [[ "$DRY_RUN" -eq 1 ]]; then
    printf '[DRY-RUN] sudo '
    printf '%q ' "$@"
    printf '\n'
    return 0
  fi
  sudo_prefix "$@"
}

fail() {
  echo "[PREFLIGHT FAILED] $*" >&2
  exit 1
}

read_env_var() {
  local key="$1"
  local file="$2"
  python3 - "$file" "$key" <<'PY'
import pathlib, sys
env_path = pathlib.Path(sys.argv[1])
target = sys.argv[2]
val = ""
if env_path.is_file():
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        if k.strip() == target:
            v = v.strip()
            if len(v) >= 2 and v[0] == v[-1] and v[0] in ("'", '"'):
                v = v[1:-1]
            val = v
print(val)
PY
}

require_non_placeholder() {
  local key="$1"
  local val="$2"
  if [[ -z "$val" || "$val" == *"CHANGE_ME"* ]]; then
    fail "${ENV_FILE}: ${key} is empty or still set to CHANGE_ME."
  fi
}

check_local_bind_ip() {
  local key="$1"
  local ip_val="$2"
  local allow_loopback="${3:-0}"
  if [[ -z "$ip_val" || "$ip_val" == "0.0.0.0" || "$ip_val" == "::" || "$ip_val" == *"CHANGE_ME"* ]]; then
    fail "${ENV_FILE}: ${key}='${ip_val}' must be a specific LAN/Tailscale/loopback IP, never 0.0.0.0 or CHANGE_ME."
  fi
  if [[ "$allow_loopback" -eq 0 && "$ip_val" == "127.0.0.1" ]]; then
    fail "${ENV_FILE}: ${key}='127.0.0.1' prevents VM1 from scraping/probing over LAN. Set ${key} to this host's LAN IP."
  fi
  if [[ "$SKIP_IP_CHECK" -eq 0 ]] && command -v ip >/dev/null 2>&1; then
    if ! ip -o addr show | awk '{print $4}' | cut -d/ -f1 | grep -Fxq "$ip_val"; then
      fail "${ENV_FILE}: ${key}='${ip_val}' is not assigned to any local network interface on this machine."
    fi
  fi
}

echo "=== [1/3] Preflight checks for role '${ROLE}' ==="
command -v python3 >/dev/null 2>&1 || fail "python3 is not installed."
if [[ "$DRY_RUN" -eq 0 ]]; then
  command -v docker >/dev/null 2>&1 || fail "docker is not installed."
  sudo_prefix docker compose version >/dev/null 2>&1 || fail "docker compose v2 plugin is not available."
fi

[[ -f "$ENV_FILE" ]] || fail "Missing ${ENV_FILE}. Copy .env.example to ${ENV_FILE} and fill in machine values first."

case "$ROLE" in
  vm2)
    PG_PASS="$(read_env_var WORKLOAD_PG_PASSWORD "$ENV_FILE")"
    BIND_IP="$(read_env_var WORKLOAD_APP_BIND_IP "$ENV_FILE")"
    ADMIN_IP="$(read_env_var WORKLOAD_ADMIN_BIND_IP "$ENV_FILE")"
    FAULT_EN="$(read_env_var WORKLOAD_FAULT_ENABLED "$ENV_FILE")"
    FAULT_TOK="$(read_env_var WORKLOAD_FAULT_TOKEN "$ENV_FILE")"

    require_non_placeholder "WORKLOAD_PG_PASSWORD" "$PG_PASS"
    check_local_bind_ip "WORKLOAD_APP_BIND_IP" "$BIND_IP" 0
    check_local_bind_ip "WORKLOAD_ADMIN_BIND_IP" "${ADMIN_IP:-127.0.0.1}" 1
    if [[ "${FAULT_EN:-0}" == "1" && -z "$FAULT_TOK" ]]; then
      fail "${ENV_FILE}: WORKLOAD_FAULT_ENABLED=1 requires a non-empty WORKLOAD_FAULT_TOKEN."
    fi
    ;;

  ec2)
    TS_IP="$(read_env_var CLOUD_TAILSCALE_IP "$ENV_FILE")"
    ADMIN_IP="$(read_env_var CLOUD_ADMIN_BIND_IP "$ENV_FILE")"
    FAULT_EN="$(read_env_var CLOUD_FAULT_ENABLED "$ENV_FILE")"
    FAULT_TOK="$(read_env_var CLOUD_FAULT_TOKEN "$ENV_FILE")"

    check_local_bind_ip "CLOUD_TAILSCALE_IP" "$TS_IP" 0
    if [[ ! "$TS_IP" =~ ^100\. ]]; then
      fail "${ENV_FILE}: CLOUD_TAILSCALE_IP='${TS_IP}' must be a Tailscale CGNAT address (100.x.y.z)."
    fi
    check_local_bind_ip "CLOUD_ADMIN_BIND_IP" "${ADMIN_IP:-127.0.0.1}" 1
    if [[ "${FAULT_EN:-0}" == "1" && -z "$FAULT_TOK" ]]; then
      fail "${ENV_FILE}: CLOUD_FAULT_ENABLED=1 requires a non-empty CLOUD_FAULT_TOKEN."
    fi
    ;;

  vm1)
    WORKLOAD_IP_VAL="$(read_env_var WORKLOAD_IP "$ENV_FILE")"
    GF_PASS="$(read_env_var GF_SECURITY_ADMIN_PASSWORD "$ENV_FILE")"
    PG_PASS="$(read_env_var POSTGRES_PASSWORD "$ENV_FILE")"
    TG_TOKEN="$(read_env_var TELEGRAM_BOT_TOKEN "$ENV_FILE")"
    DEADMAN_URL_VAL="$(read_env_var DEADMAN_URL "$ENV_FILE")"

    require_non_placeholder "WORKLOAD_IP" "$WORKLOAD_IP_VAL"
    require_non_placeholder "GF_SECURITY_ADMIN_PASSWORD" "$GF_PASS"
    require_non_placeholder "POSTGRES_PASSWORD" "$PG_PASS"

    [[ -f "$INVENTORY_FILE" ]] || fail "Missing ${INVENTORY_FILE}. Copy deploy/inventories/inventory.example.yml to ${INVENTORY_FILE} and fill in lab IPs."
    if grep -Eq "CHANGE_ME|cloud\.example\.com" "$INVENTORY_FILE"; then
      fail "${INVENTORY_FILE} still contains CHANGE_ME or cloud.example.com placeholders."
    fi

    # Shared secret synchronization for Alertmanager (container user nobody = UID 65534)
    AM_DIR="deploy/vm1-monitoring/alertmanager"
    TG_FILE="${AM_DIR}/telegram_bot_token"
    DM_FILE="${AM_DIR}/deadman_token"

    if [[ -n "$TG_TOKEN" ]]; then
      echo "Syncing TELEGRAM_BOT_TOKEN to ${TG_FILE} (mode 600, uid 65534)..."
      if [[ "$DRY_RUN" -eq 0 ]]; then
        install -m 600 /dev/null "$TG_FILE"
        printf '%s\n' "$TG_TOKEN" > "$TG_FILE"
        sudo_prefix chown 65534 "$TG_FILE" 2>/dev/null || true
      else
        echo "[DRY-RUN] write ${TG_FILE} (chmod 600, chown 65534)"
      fi
    elif [[ ! -f "$TG_FILE" ]]; then
      echo "Creating placeholder ${TG_FILE} (TELEGRAM_BOT_TOKEN empty in ${ENV_FILE})..."
      if [[ "$DRY_RUN" -eq 0 ]]; then
        install -m 600 /dev/null "$TG_FILE"
        printf '000000000:placeholder-token\n' > "$TG_FILE"
        sudo_prefix chown 65534 "$TG_FILE" 2>/dev/null || true
      fi
    fi

    if [[ -n "$DEADMAN_URL_VAL" ]]; then
      if [[ "$DRY_RUN" -eq 0 ]]; then
        [[ -s "$DM_FILE" ]] || fail "DEADMAN_URL is set in ${ENV_FILE}, but ${DM_FILE} is missing or empty."
        sudo_prefix chmod 600 "$DM_FILE" 2>/dev/null || true
        sudo_prefix chown 65534 "$DM_FILE" 2>/dev/null || true
      else
        echo "[DRY-RUN] verify ${DM_FILE} exists and chown 65534"
      fi
    elif [[ ! -f "$DM_FILE" && "$DRY_RUN" -eq 0 ]]; then
      install -m 600 /dev/null "$DM_FILE"
      sudo_prefix chown 65534 "$DM_FILE" 2>/dev/null || true
    fi

    echo "Compiling targets and topology DAG from ${INVENTORY_FILE}..."
    run_cmd python3 src/tools/render_targets.py --inventory-file "$INVENTORY_FILE"
    ;;
esac

echo "=== [2/3] Validating Docker Compose specification ==="
PROFILE_ARGS=()
if [[ "$WITH_SIM" -eq 1 && "$ROLE" != "ec2" ]]; then
  PROFILE_ARGS=(--profile sim)
fi

case "$ROLE" in
  vm1) COMPOSE_FILE="deploy/vm1-monitoring/compose.yaml" ;;
  vm2) COMPOSE_FILE="deploy/vm2-workload/compose.yaml" ;;
  ec2) COMPOSE_FILE="deploy/ec2-cloud/compose.yaml" ;;
esac

run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" config -q

if [[ "$CHECK_ONLY" -eq 1 ]]; then
  echo "=== [3/3] Preflight & config validation PASSED (--check-only) ==="
  exit 0
fi

echo "=== [3/3] Applying idempotent stack convergence for '${ROLE}' ==="
case "$ROLE" in
  vm1)
    run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" up -d --build --remove-orphans
    ;;
  vm2)
    run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" pull
    run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" "${PROFILE_ARGS[@]}" up -d --remove-orphans
    ;;
  ec2)
    run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" pull
    run_sudo docker compose --env-file "$ENV_FILE" -f "$COMPOSE_FILE" up -d --remove-orphans
    if [[ -f /etc/caddy/Caddyfile ]] && command -v caddy >/dev/null 2>&1; then
      run_sudo caddy validate --config /etc/caddy/Caddyfile
    fi
    ;;
esac

echo "Bootstrap for '${ROLE}' completed cleanly."
