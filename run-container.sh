#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_TAG="${IMAGE_TAG:-free-pop3-to-gmail:latest}"

ROOT_DIR="$(pwd)"

mkdir -p "${ROOT_DIR}/logs" "${ROOT_DIR}/state" "${ROOT_DIR}/secrets" "${ROOT_DIR}/config"

ENV_FILE=()
if [[ -f "${ROOT_DIR}/.env" ]]; then
  ENV_FILE=(--env-file "${ROOT_DIR}/.env")
fi

"${ENGINE}" run --rm \
  --userns=keep-id \
  --user "$(id -u):$(id -g)" \
  "${ENV_FILE[@]}" \
  -e APP__CONFIG_PATH=/app/config/config.toml \
  -e RUST_LOG="${RUST_LOG:-info}" \
  -v "${ROOT_DIR}/logs:/app/logs:Z" \
  -v "${ROOT_DIR}/state:/app/state:Z" \
  -v "${ROOT_DIR}/secrets:/app/secrets:Z" \
  -v "${ROOT_DIR}/config:/app/config:Z" \
  "${IMAGE_TAG}"
