#!/usr/bin/env bash
set -euo pipefail

RUNTIME_DIR="${RUNTIME_DIR:-/opt/free-pop3-to-gmail/runtime}"
RUNNING_FILE="${RUNNING_FILE:-${RUNTIME_DIR}/running}"
SUCCESS_FILE="${SUCCESS_FILE:-${RUNTIME_DIR}/last_success}"
TIMER_UNIT="${TIMER_UNIT:-free-pop3-to-gmail.timer}"
NOW="$(date +%s)"
SUCCESS_MAX_AGE="${SUCCESS_MAX_AGE:-3000}"
RUNNING_MAX_AGE="${RUNNING_MAX_AGE:-1800}"

mtime() {
  stat -c %Y "$1"
}

if ! systemctl is-active --quiet "${TIMER_UNIT}"; then
  echo "timer inactive"
  exit 1
fi

if [[ -e "${RUNNING_FILE}" ]]; then
  running_age=$(( NOW - $(mtime "${RUNNING_FILE}") ))
  if (( running_age > RUNNING_MAX_AGE )); then
    echo "run marker too old"
    exit 1
  fi
  exit 0
fi

if [[ ! -e "${SUCCESS_FILE}" ]]; then
  echo "missing success marker"
  exit 1
fi

success_age=$(( NOW - $(mtime "${SUCCESS_FILE}") ))
if (( success_age > SUCCESS_MAX_AGE )); then
  echo "last success too old"
  exit 1
fi

exit 0
