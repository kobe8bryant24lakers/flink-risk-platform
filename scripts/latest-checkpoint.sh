#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
job_id="${1:-${JOB_ID:-}}"

if [[ -z "$job_id" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/latest-checkpoint.sh <job-id>
  JOB_ID=<job-id> make recovery-point

Optional:
  FLINK_REST_URL=http://localhost:18081
USAGE
  exit 64
fi

leader_record="$($repo_root/scripts/find-flink-leader.sh)"
IFS=$'\t' read -r _ flink_rest_url <<<"$leader_record"

curl --fail --silent --show-error \
  "$flink_rest_url/jobs/$job_id/checkpoints" | \
  jq -er '.latest.completed.external_path | select(type == "string" and length > 0)'
