#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_NAME="${IMAGE_NAME:-$(sed -nE 's/^name = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
APP_VERSION="${APP_VERSION:-$(sed -nE 's/^version = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
IMAGE_TAG="${IMAGE_TAG:-${IMAGE_NAME}:${APP_VERSION}}"
RUST_VERSION="${RUST_VERSION:-$(sed -nE 's/^rust-version = \"([^\"]+)\"$/\1/p' Cargo.toml)}"
FORCE_BUILD="${FORCE_BUILD:-0}"

if [[ "${FORCE_BUILD}" != "1" ]] && "${ENGINE}" image inspect "${IMAGE_TAG}" >/dev/null 2>&1; then
  echo "image_exists_skip_build tag=${IMAGE_TAG}"
  exit 0
fi

"${ENGINE}" build \
  --build-arg "RUST_VERSION=${RUST_VERSION}" \
  -f Containerfile \
  -t "${IMAGE_TAG}" \
  .

echo "image_built tag=${IMAGE_TAG}"
