#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_TAG="${IMAGE_TAG:-free-pop3-to-gmail:latest}"
RUST_VERSION="${RUST_VERSION:-$(sed -nE 's/^rust-version = \"([^\"]+)\"$/\1/p' Cargo.toml)}"

"${ENGINE}" build \
  --build-arg "RUST_VERSION=${RUST_VERSION}" \
  -f Containerfile \
  -t "${IMAGE_TAG}" \
  .
