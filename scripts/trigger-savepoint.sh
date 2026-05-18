#!/usr/bin/env bash
set -euo pipefail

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

docker compose -f infra/docker-compose/compose.yaml exec jobmanager "${savepoint_cmd[@]}"
