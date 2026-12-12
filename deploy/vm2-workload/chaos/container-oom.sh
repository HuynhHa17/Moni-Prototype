#!/bin/sh
# L19 container-oom: runs INSIDE the postgres container (busybox sh), fed on stdin by demo.sh:
#   sudo docker compose ... exec -T postgres sh -s < deploy/vm2-workload/chaos/container-oom.sh
# Phase 1: hold ~82 % of the container's mem_limit for HOLD_S seconds -> ContainerHighMemory (> 70 %, for: 2m).
# Stop (demo.sh) kills this `sh -s` first, so phase 2 never runs after a stop.
# Phase 2: ask for a buffer as large as the limit -> the kernel OOM-kills this dd, not PostgreSQL
#          (the largest task in the cgroup is killed) -> HostOomKill.
# A blocked `dd | sleep` keeps its buffer resident: dd read it from /dev/zero and waits on the pipe.
set -eu
HOLD_S="${HOLD_S:-200}"
if [ -r /sys/fs/cgroup/memory.max ]; then            # cgroup v2
  max=$(cat /sys/fs/cgroup/memory.max)
  cur=$(cat /sys/fs/cgroup/memory.current)
else                                                  # cgroup v1
  max=$(cat /sys/fs/cgroup/memory/memory.limit_in_bytes)
  cur=$(cat /sys/fs/cgroup/memory/memory.usage_in_bytes)
fi
case "$max" in
  max|9223372036854*) echo "container-oom: no memory limit on this container" >&2; exit 1 ;;
esac
hold=$(( max * 82 / 100 - cur ))
[ "$hold" -gt 0 ] || hold=$(( max / 10 ))
echo "container-oom: limit $(( max / 1048576 )) MiB, used $(( cur / 1048576 )) MiB, holding $(( hold / 1048576 )) MiB for ${HOLD_S}s"
dd if=/dev/zero bs="$hold" count=1 2>/dev/null | sleep "$HOLD_S" || true
echo "container-oom: asking for $(( max / 1048576 )) MiB to trigger the OOM killer"
dd if=/dev/zero of=/dev/null bs="$max" count=1 2>/dev/null || true
