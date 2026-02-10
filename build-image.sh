#!/usr/bin/env bash
set -euo pipefail

ENGINE="${ENGINE:-podman}"
IMAGE_TAG="${IMAGE_TAG:-free-pop3-to-gmail:latest}"

"${ENGINE}" build -f Containerfile -t "${IMAGE_TAG}" .
