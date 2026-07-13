#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

docker compose -f "$repo_root/infra/docker-compose/compose.yaml" \
  up -d --build --wait --wait-timeout 180
