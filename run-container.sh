#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_NAME="${IMAGE_NAME:-$(sed -nE 's/^name = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
APP_VERSION="${APP_VERSION:-$(sed -nE 's/^version = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
IMAGE_TAG="${IMAGE_TAG:-${IMAGE_NAME}:${APP_VERSION}}"

ROOT_DIR="$(pwd)"
UID_GID="$(id -u):$(id -g)"

mkdir -p "${ROOT_DIR}/logs" "${ROOT_DIR}/state" "${ROOT_DIR}/secrets" "${ROOT_DIR}/config"

ENV_FILE=()
if [[ -f "${ROOT_DIR}/.env" ]]; then
  ENV_FILE=(--env-file "${ROOT_DIR}/.env")
fi

RUNTIME_ARGS=(--rm --user "${UID_GID}")
MOUNT_SUFFIX=""

case "${ENGINE}" in
  podman)
    RUNTIME_ARGS+=(--userns=keep-id)
    MOUNT_SUFFIX=":Z"
    ;;
  docker)
    ;;
  *)
    echo "unsupported ENGINE: ${ENGINE} (expected podman or docker)" >&2
    exit 1
    ;;
esac

"${ENGINE}" run \
  "${RUNTIME_ARGS[@]}" \
  "${ENV_FILE[@]}" \
  -e APP__CONFIG_PATH=/app/config/config.toml \
  -e RUST_LOG="${RUST_LOG:-info}" \
  -v "${ROOT_DIR}/logs:/app/logs${MOUNT_SUFFIX}" \
  -v "${ROOT_DIR}/state:/app/state${MOUNT_SUFFIX}" \
  -v "${ROOT_DIR}/secrets:/app/secrets${MOUNT_SUFFIX}" \
  -v "${ROOT_DIR}/config:/app/config${MOUNT_SUFFIX}" \
  "${IMAGE_TAG}"
