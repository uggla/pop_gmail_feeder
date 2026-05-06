#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_NAME="${IMAGE_NAME:-$(sed -nE 's/^name = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
APP_VERSION="${APP_VERSION:-$(sed -nE 's/^version = \"([^\"]+)\"$/\1/p' Cargo.toml | head -n1)}"
IMAGE_TAG="${IMAGE_TAG:-${IMAGE_NAME}:${APP_VERSION}}"
RUST_VERSION="${RUST_VERSION:-$(sed -nE 's/^rust-version = \"([^\"]+)\"$/\1/p' Cargo.toml)}"

"${ENGINE}" build \
  --build-arg "RUST_VERSION=${RUST_VERSION}" \
  -f Containerfile \
  -t "${IMAGE_TAG}" \
  .
