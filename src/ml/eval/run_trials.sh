#!/usr/bin/env bash
# ML-07: run the moni-ml lab trials unattended, one scenario at a time.
#
# 19/12: 4 of 7 trials were invalid (one stopped after 1.6 s, three scenarios overlapping, one run
# while model_ready = 0). This runner follows the protocol instead:
#   - one scenario at a time, interleaved (db-degrade, mem-leak, disk-full-slow, ...), ROUNDS rounds;
#   - before each trial, wait until moni_ml_model_ready = 1 for the three models (skip after 30 min);
#   - stop each scenario after its own duration, so the test window covers the whole fault;
#   - GAP_S seconds of quiet between trials.
# Every trial is one line in a CSV next to the log, for cli.py --live --start/--train-until.
#
# Run on VM1 from the repo root, detached so an SSH drop does not stop it:
#   nohup bash src/ml/eval/run_trials.sh > /home/moni/bench/ml-trials.log 2>&1 &
# Show the plan only:
#   bash src/ml/eval/run_trials.sh --plan
set -euo pipefail

ROUNDS="${ROUNDS:-5}"
GAP_S="${GAP_S:-600}"
READY_TIMEOUT_S="${READY_TIMEOUT_S:-1800}"
# Prometheus listens on MONITORING_BIND_IP only (SEC-01), never on 127.0.0.1.
_REPO_ENV="$(dirname "${BASH_SOURCE[0]}")/../../../.env"
_BIND_IP="$(sed -n 's/^MONITORING_BIND_IP=//p' "$_REPO_ENV" 2>/dev/null | tail -n 1)"
PROM_URL="${PROM_URL:-http://${_BIND_IP:-127.0.0.1}:9090}"
OUT_DIR="${OUT_DIR:-/home/moni/bench}"
ONLY_SCENARIO="${ONLY_SCENARIO:-}"
export VM2_SSH="${VM2_SSH:-vm2}"
export EC2_SSH="${EC2_SSH:-ec2}"

DB_LENGTHS=(60 120 210)

# One line per trial: scenario, its env setting, seconds to wait before `stop`.
plan() {
  local r deg
  for ((r = 0; r < ROUNDS; r++)); do
    deg="${DB_LENGTHS[$((r % 3))]}"
    if [[ -z "$ONLY_SCENARIO" || "$ONLY_SCENARIO" == "db-degrade" ]]; then
      # db-degrade: degrade + 75 s outage + 60 s for postgres to come back
      echo "db-degrade DB_DEGRADE_SECONDS=${deg} $((deg + 75 + 60))"
    fi
    if [[ -z "$ONLY_SCENARIO" || "$ONLY_SCENARIO" == "mem-leak" ]]; then
      # mem-leak: 480 s ramp + 240 s hold + 30 s release
      echo "mem-leak MEM_RAMP_SECONDS=480 $((480 + 240 + 30))"
    fi
    if [[ -z "$ONLY_SCENARIO" || "$ONLY_SCENARIO" == "disk-full-slow" ]]; then
      # disk-full-slow: 900 s fill + 180 s for FilesystemAlmostFull (for: 2m) to fire
      echo "disk-full-slow DISK_SLOW_SECONDS=900 $((900 + 180))"
    fi
  done
}

if [[ "${1:-}" == "--plan" ]]; then
  echo "# scenario setting stop_after_s (ROUNDS=${ROUNDS}, GAP_S=${GAP_S})"
  plan
  exit 0
fi

cd "$(dirname "${BASH_SOURCE[0]}")/../../.."
[[ -x ./demo.sh || -f ./demo.sh ]] || { echo "[ERROR] demo.sh not found: run from the repo on VM1" >&2; exit 2; }
mkdir -p "$OUT_DIR"
CSV="$OUT_DIR/ml-trials-$(date -u +%Y%m%dT%H%M%SZ).csv"
echo "scenario,setting,start_utc,stop_utc,ready" > "$CSV"

models_ready() {
  curl -s -G "$PROM_URL/api/v1/query" \
    --data-urlencode 'query=max(moni_ml_model_ready{model="multimodal_iforest",host="workload-vm2"})' \
    | python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "0")'
}

wait_ready() {
  local waited=0
  while [[ "$(models_ready 2>/dev/null || echo 0)" != "1" ]]; do
    if (( waited >= READY_TIMEOUT_S )); then
      return 1
    fi
    sleep 30
    waited=$((waited + 30))
  done
}

echo "[INFO] $(date -u +%FT%TZ) start: ROUNDS=${ROUNDS} GAP_S=${GAP_S} PROM_URL=${PROM_URL} -> ${CSV}"
curl -s -m 5 -o /dev/null "$PROM_URL/-/ready" || { echo "[ERROR] Prometheus không trả lời tại ${PROM_URL} (đặt PROM_URL=...)" >&2; exit 2; }
# fd 3: ssh inside demo.sh would otherwise read the plan from stdin
while read -r -u 3 scenario setting stop_after; do
  if ! wait_ready; then
    echo "[SKIP] $(date -u +%FT%TZ) ${scenario} ${setting}: model_ready != 1 after ${READY_TIMEOUT_S}s"
    echo "${scenario},${setting},,,0" >> "$CSV"
    continue
  fi
  start_utc="$(date -u +%FT%TZ)"
  echo "[RUN ] ${start_utc} ${scenario} ${setting} (stop after ${stop_after}s)"
  env "$setting" bash ./demo.sh "$scenario" start < /dev/null
  sleep "$stop_after"
  bash ./demo.sh "$scenario" stop < /dev/null || echo "[WARN] ${scenario} stop returned non-zero"
  stop_utc="$(date -u +%FT%TZ)"
  echo "${scenario},${setting},${start_utc},${stop_utc},1" >> "$CSV"
  echo "[DONE] ${stop_utc} ${scenario}; quiet ${GAP_S}s"
  sleep "$GAP_S"
done 3< <(plan)
echo "[INFO] $(date -u +%FT%TZ) all trials done -> ${CSV}"
