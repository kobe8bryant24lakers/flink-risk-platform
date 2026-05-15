#!/usr/bin/env bash
set -euo pipefail

docker compose -f infra/docker-compose/compose.yaml up -d
