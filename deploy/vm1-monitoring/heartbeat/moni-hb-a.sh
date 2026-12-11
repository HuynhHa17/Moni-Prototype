#!/usr/bin/env bash
# MON-03 (VM1 -> hb-a): ping healthchecks.io only while the alert path works:
# - Alertmanager holds an active Watchdog (Prometheus and Alertmanager are alive);
# - L1: neither EngineTelegramSendFailing nor AlertmanagerNotificationFailed is active.
#   When the Telegram path is broken, the missing ping makes healthchecks.io report
#   through its own bot, the one channel that does not share our bot and chat.
# Sends a zero-body HEAD using a 0600 curl credential file (`-K`). Never forwards
# Alertmanager JSON payloads, labels, hostnames, or internal URLs.

set -euo pipefail

AM_URL="${AM_ALERTS_URL:-http://127.0.0.1:9093/api/v2/alerts}"
CRED_FILE="${CREDENTIALS_DIRECTORY:-/etc/moni-hb}/url"
PYTHON="${HB_PYTHON:-python3}"
CURL="${HB_CURL:-curl}"

if [[ ! -r "$CRED_FILE" ]]; then
  exit 0
fi

"$PYTHON" - "$AM_URL" <<'PY'
import json, sys, urllib.request
BROKEN_PATH = {"EngineTelegramSendFailing", "AlertmanagerNotificationFailed"}
with urllib.request.urlopen(sys.argv[1], timeout=5) as resp:
    alerts = json.loads(resp.read().decode("utf-8"))
active = {
    a.get("labels", {}).get("alertname")
    for a in alerts
    if isinstance(a, dict) and a.get("status", {}).get("state") == "active"
}
if "Watchdog" not in active:
    sys.exit(1)
broken = sorted(active & BROKEN_PATH)
if broken:
    print("hb-a: alert path broken (" + ", ".join(broken) + "), not pinging", file=sys.stderr)
    sys.exit(1)
PY

exec "$CURL" -fsS -m 10 --retry 3 --head -A "hb-a/1.0" -K "$CRED_FILE" -o /dev/null
