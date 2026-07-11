#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"

for service in jobmanager jobmanager-standby; do
  container_id="$(docker compose -f "$compose_file" ps --status running -q "$service")"
  if [[ -n "$container_id" ]]; then
    printf '%s\n' "$service"
    exit 0
  fi
done

echo "No running JobManager container is available." >&2
exit 1
