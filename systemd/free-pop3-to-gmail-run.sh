#!/usr/bin/env bash
set -euo pipefail

APP_DIR="${APP_DIR:-/opt/free-pop3-to-gmail}"
RUNTIME_DIR="${RUNTIME_DIR:-${APP_DIR}/runtime}"
LOG_FILE="${LOG_FILE:-${APP_DIR}/logs/app.log}"
LOCK_FILE="${LOCK_FILE:-${RUNTIME_DIR}/run.lock}"
RUNNING_FILE="${RUNNING_FILE:-${RUNTIME_DIR}/running}"
START_FILE="${START_FILE:-${RUNTIME_DIR}/last_start}"
SUCCESS_FILE="${SUCCESS_FILE:-${RUNTIME_DIR}/last_success}"
FAILURE_FILE="${FAILURE_FILE:-${RUNTIME_DIR}/last_failure}"
ENGINE="${ENGINE:-podman}"

mkdir -p "${RUNTIME_DIR}" "${APP_DIR}/logs"

timestamp() {
  date -u +"%Y-%m-%dT%H:%M:%SZ"
}

log_line() {
  printf '%s  INFO launcher: %s\n' "$(timestamp)" "$1" >> "${LOG_FILE}"
}

exec 9>"${LOCK_FILE}"
if ! flock -n 9; then
  log_line "run_skipped_lock_already_held"
  exit 0
fi

touch "${START_FILE}" "${RUNNING_FILE}" "${LOCK_FILE}"

cleanup() {
  rm -f "${RUNNING_FILE}"
}

trap cleanup EXIT

cd "${APP_DIR}"
log_line "run_started"

if ENGINE="${ENGINE}" ./run-container.sh; then
  touch "${SUCCESS_FILE}"
  rm -f "${FAILURE_FILE}"
  log_line "run_succeeded"
else
  status=$?
  touch "${FAILURE_FILE}"
  log_line "run_failed status=${status}"
  exit "${status}"
fi
