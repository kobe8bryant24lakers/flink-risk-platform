#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
restore_path="${1:-${RESTORE_PATH:-}}"
if [[ -z "$restore_path" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/recover-job.sh <completed-checkpoint-or-savepoint-path>
  RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover

Only use a completed checkpoint path reported by the Flink REST API or UI.
USAGE
  exit 64
fi

export RESTORE_PATH="$restore_path"
exec "$repo_root/scripts/submit-job.sh"
