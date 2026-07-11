#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"
job_id="${1:-${JOB_ID:-}}"
savepoint_dir="${SAVEPOINT_DIR:-}"

if [[ -z "$job_id" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/trigger-savepoint.sh <job-id>
  JOB_ID=<job-id> make savepoint

Optional:
  SAVEPOINT_DIR=s3://flink-risk/savepoints
USAGE
  exit 64
fi

savepoint_cmd=(/opt/flink/bin/flink savepoint "$job_id")
if [[ -n "$savepoint_dir" ]]; then
  savepoint_cmd+=("$savepoint_dir")
fi

jobmanager_service="$($repo_root/scripts/select-running-jobmanager.sh)"
docker compose -f "$compose_file" exec -T "$jobmanager_service" "${savepoint_cmd[@]}"
