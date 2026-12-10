#!/usr/bin/env bash
# MON-03 (VM1 -> hb-a): Verify Alertmanager currently holds an active Watchdog alert
# before firing a zero-body HEAD ping using a 0600 curl credential file (`-K`).
# Never forwards Alertmanager JSON payloads, labels, hostnames, or internal URLs.

set -euo pipefail

AM_URL="${AM_WATCHDOG_URL:-http://127.0.0.1:9093/api/v2/alerts?filter=alertname%3D%22Watchdog%22}"
CRED_FILE="${CREDENTIALS_DIRECTORY:-/etc/moni-hb}/url"

if [[ ! -r "$CRED_FILE" ]]; then
  exit 0
fi

python3 - "$AM_URL" <<'PY'
import json, sys, urllib.request
url = sys.argv[1]
with urllib.request.urlopen(url, timeout=5) as resp:
    alerts = json.loads(resp.read().decode("utf-8"))
active = [
    a for a in alerts
    if isinstance(a, dict)
    and a.get("labels", {}).get("alertname") == "Watchdog"
    and a.get("status", {}).get("state") == "active"
]
if not active:
    sys.exit(1)
PY

exec curl -fsS -m 10 --retry 3 --head -A "hb-a/1.0" -K "$CRED_FILE" -o /dev/null
