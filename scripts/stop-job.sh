#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"
job_id="${1:-${JOB_ID:-}}"
savepoint_dir="${SAVEPOINT_DIR:-s3://flink-risk/savepoints}"

if [[ -z "$job_id" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/stop-job.sh <job-id>
  JOB_ID=<job-id> make stop

Optional:
  SAVEPOINT_DIR=s3://flink-risk/savepoints
USAGE
  exit 64
fi

jobmanager_service="$($repo_root/scripts/select-running-jobmanager.sh)"
docker compose -f "$compose_file" exec -T "$jobmanager_service" \
  /opt/flink/bin/flink stop \
  --savepointPath "$savepoint_dir" \
  --drain \
  "$job_id"
