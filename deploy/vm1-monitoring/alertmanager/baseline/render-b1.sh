#!/bin/sh
# L30: render B1's config at container start. Alertmanager cannot read chat_id from the
# environment, so this script either puts TELEGRAM_CHAT_ID_BASELINE (AM_B1_CHAT_ID) in
# place of the placeholder, or removes the whole Telegram block when it is empty.
# Usage: render-b1.sh <in.yml> <out.yml>
set -eu
in="$1"; out="$2"
chat="${AM_B1_CHAT_ID:-}"
if [ -z "$chat" ]; then
  sed '/# >>> B1_TELEGRAM/,/# <<< B1_TELEGRAM/d' "$in" > "$out"
else
  case "$chat" in
    -[0-9]*|[0-9]*) ;;
    *) echo "render-b1: TELEGRAM_CHAT_ID_BASELINE phải là số (vd -100...)" >&2; exit 1 ;;
  esac
  if printf '%s' "${chat#-}" | grep -q '[^0-9]'; then
    echo "render-b1: TELEGRAM_CHAT_ID_BASELINE phải là số (vd -100...)" >&2; exit 1
  fi
  sed "s/chat_id: -1000000000001\$/chat_id: $chat/" "$in" > "$out"
fi
