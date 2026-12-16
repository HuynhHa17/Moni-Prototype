#!/usr/bin/env bash
# Cut what VM1 (the monitoring core) sees of VM2, for demos of lost observation vs a real outage (L36).
#
#   sudo netcut.sh icmp  start <hold_s> <vm1_ip>...   drop only ICMP echo from VM1: "ping blocked",
#                                                      every exporter still scrapes (W2 / E1 case)
#   sudo netcut.sh full  start <hold_s> <vm1_ip>...   VM2 dark to VM1: ICMP and every TCP port
#                                                      except 22, also Docker-published ports (E4 case)
#   sudo netcut.sh stop                               remove everything this script added
#   sudo netcut.sh status                             show the rules in place
#
# Safety:
# * all rules live in two chains of our own, MONI_NETCUT_IN (jumped from INPUT, position 1)
#   and MONI_NETCUT_FWD (jumped from DOCKER-USER, position 1); stop deletes the jumps and the
#   chains, nothing else is touched;
# * tcp/22 is returned before any drop, so SSH from VM1 (new and already open) keeps working;
# * no "ESTABLISHED,RELATED -j ACCEPT" before the drops: Prometheus scrapes over keep-alive
#   connections that are already ESTABLISHED, and they must be cut too;
# * Docker-published ports (cAdvisor, postgres-exporter, gpu-sim) are DNAT-ed and go through
#   FORWARD, not INPUT: hence the DOCKER-USER chain;
# * a guard process (moni_netcut_guard) runs stop after hold_s (at most 600 s) even if nobody does;
# * UDP is not dropped: Tailscale's WireGuard packets keep flowing, only what rides inside
#   the tunnel from VM1's Tailscale address (ICMP, TCP) is dropped.
# VM2's narrow sudoers rule must name this file by its absolute path (like disktest.sh).
set -euo pipefail

IN=MONI_NETCUT_IN
FWD=MONI_NETCUT_FWD
MAX_HOLD=600
LOG_TAG=moni-chaos
SELF="$(readlink -f "${BASH_SOURCE[0]}")"

log() { echo "netcut: $*" | tee -a "${MONI_NETCUT_LOG:-/var/log/moni-netcut.log}" | systemd-cat -t "$LOG_TAG" 2>/dev/null || true; }

have_chain() { iptables -n -L "$1" >/dev/null 2>&1; }

do_stop() {
  pkill -f '[m]oni_netcut_guard' 2>/dev/null || true
  while iptables -C INPUT -j "$IN" 2>/dev/null; do iptables -D INPUT -j "$IN"; done
  if have_chain DOCKER-USER; then
    while iptables -C DOCKER-USER -j "$FWD" 2>/dev/null; do iptables -D DOCKER-USER -j "$FWD"; done
  fi
  for chain in "$IN" "$FWD"; do
    if have_chain "$chain"; then iptables -F "$chain"; iptables -X "$chain"; fi
  done
  log "removed"
}

valid_ip() {
  [[ "$1" =~ ^([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})\.([0-9]{1,3})$ ]] || return 1
  local part
  for part in "${BASH_REMATCH[@]:1}"; do (( part <= 255 )) || return 1; done
  [[ "$1" != 127.* && "$1" != 0.* ]]
}

do_start() {
  local mode="$1" hold="$2"; shift 2
  [[ "$hold" =~ ^[0-9]+$ ]] && (( hold >= 30 && hold <= MAX_HOLD )) \
    || { echo "hold_s phải là số giây từ 30 đến ${MAX_HOLD}" >&2; exit 2; }
  (( $# >= 1 )) || { echo "thiếu IP của VM1" >&2; exit 2; }
  local ip
  for ip in "$@"; do valid_ip "$ip" || { echo "IP không hợp lệ: $ip" >&2; exit 2; }; done
  do_stop >/dev/null 2>&1 || true

  iptables -N "$IN"
  iptables -A "$IN" -p tcp --dport 22 -j RETURN
  for ip in "$@"; do
    if [[ "$mode" == icmp ]]; then
      iptables -A "$IN" -s "$ip" -p icmp --icmp-type echo-request -j DROP
    else
      iptables -A "$IN" -s "$ip" -p icmp -j DROP
      iptables -A "$IN" -s "$ip" -p tcp -j DROP
    fi
  done
  if [[ "$mode" == full ]]; then
    have_chain DOCKER-USER || { do_stop; echo "không có chain DOCKER-USER (Docker chưa chạy?)" >&2; exit 1; }
    iptables -N "$FWD"
    for ip in "$@"; do iptables -A "$FWD" -s "$ip" -p tcp -j DROP; done
    iptables -I DOCKER-USER 1 -j "$FWD"
  fi
  iptables -I INPUT 1 -j "$IN"

  nohup bash -c "exec -a moni_netcut_guard bash -c 'sleep ${hold}; bash \"${SELF}\" stop'" >/dev/null 2>&1 </dev/null &
  log "${mode}: dropping from $* for ${hold}s (guard pid $!)"
}

do_status() {
  for chain in "$IN" "$FWD"; do
    if have_chain "$chain"; then iptables -n -v -L "$chain"; else echo "$chain: không có"; fi
  done
  pgrep -af '[m]oni_netcut_guard' || echo "guard: không chạy"
}

[[ $EUID -eq 0 ]] || { echo "cần chạy bằng sudo" >&2; exit 1; }
case "${1:-}" in
  icmp|full)
    [[ "${2:-}" == start ]] || { echo "dùng: $0 icmp|full start <hold_s> <vm1_ip>..." >&2; exit 2; }
    mode="$1"; shift 2
    do_start "$mode" "${1:-}" "${@:2}"
    ;;
  stop) do_stop ;;
  status) do_status ;;
  *) echo "dùng: $0 icmp|full start <hold_s> <vm1_ip>... | stop | status" >&2; exit 2 ;;
esac
