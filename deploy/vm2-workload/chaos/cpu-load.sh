#!/usr/bin/env bash
set -euo pipefail

EXPECTED_HOST="${CPU_LOAD_HOST:-workload-vm2}"
MAX_SECONDS=1800
LOG_FILE="${CPU_LOAD_LOG:-$HOME/cpu-load.log}"

usage() {
  echo "Cách dùng: $0 [-w số_worker] [-p phần_trăm_mỗi_worker] [-d số_giây]"
  echo "  -w  số tiến trình tải, 1..$(nproc) (mặc định: bằng nproc)"
  echo "  -p  duty-cycle mỗi worker, 10..100% (mặc định: 100; dùng ~50 cho cpu-anomaly dưới ngưỡng tĩnh 85%)"
  echo "  -d  thời lượng, 10..$MAX_SECONDS giây (mặc định: 360)"
}

log() {
  local line
  line="$(date -u +%Y-%m-%dT%H:%M:%SZ) $*"
  echo "$line"
  echo "$line" >> "$LOG_FILE"
  # L21: also to journald, where Alloy ships it to Loki (service="moni-chaos").
  if command -v systemd-cat >/dev/null 2>&1; then echo "cpu-load: $*" | systemd-cat -t moni-chaos; fi
}

workers="$(nproc)"
pct=100
seconds=360
while getopts "w:p:d:h" opt; do
  case "$opt" in
    w) workers="$OPTARG" ;;
    p) pct="$OPTARG" ;;
    d) seconds="$OPTARG" ;;
    h) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done

if [[ "$(hostname)" != "$EXPECTED_HOST" ]]; then
  echo "Từ chối: máy này là $(hostname), chỉ chạy trên $EXPECTED_HOST." >&2
  exit 1
fi
if ! [[ "$workers" =~ ^[0-9]+$ ]] || (( workers < 1 || workers > $(nproc) )); then
  echo "Số worker phải từ 1 đến $(nproc)." >&2
  exit 2
fi
if ! [[ "$pct" =~ ^[0-9]+$ ]] || (( pct < 10 || pct > 100 )); then
  echo "Duty-cycle (-p) phải từ 10 đến 100%." >&2
  exit 2
fi
if ! [[ "$seconds" =~ ^[0-9]+$ ]] || (( seconds < 10 || seconds > MAX_SECONDS )); then
  echo "Thời lượng phải từ 10 đến $MAX_SECONDS giây." >&2
  exit 2
fi

pids=()
cleanup() {
  trap - EXIT INT TERM
  if ((${#pids[@]})); then
    kill "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
  log "KẾT THÚC host=$(hostname) workers=$workers pct=${pct}%"
}
trap cleanup EXIT
trap 'log "DỪNG SỚM theo yêu cầu"; exit 130' INT TERM

log "BẮT ĐẦU host=$(hostname) workers=$workers/$(nproc) pct=${pct}% seconds=$seconds"
for ((i = 0; i < workers; i++)); do
  if (( pct == 100 )); then
    timeout "$seconds" nice -n 10 yes > /dev/null &
  else
    nice -n 10 python3 -c '
import signal, sys, time
signal.signal(signal.SIGTERM, lambda *_: sys.exit(0))
signal.signal(signal.SIGINT, lambda *_: sys.exit(0))
dur = float(sys.argv[2])
duty = max(0.1, min(1.0, float(sys.argv[3]) / 100.0))
period = 0.2
busy = period * duty
rest = max(0.0, period - busy)
end = time.monotonic() + dur
while time.monotonic() < end:
    t_busy = time.monotonic() + busy
    while time.monotonic() < t_busy:
        pass
    if rest > 0:
        time.sleep(rest)
' moni_cpu_duty_worker "$seconds" "$pct" &
  fi
  pids+=("$!")
done
wait "${pids[@]}" 2>/dev/null || true
