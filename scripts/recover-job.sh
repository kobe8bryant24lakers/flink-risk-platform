#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/recovery-common.sh
source "$repo_root/scripts/lib/recovery-common.sh"

if (( $# > 1 )); then
  echo "Usage: ./scripts/recover-job.sh [completed-checkpoint-or-savepoint-path]" >&2
  exit 64
fi

argument_path="${1:-}"
if [[ -n "${RESTORE_PATH:-}" && -n "${SAVEPOINT_PATH:-}" \
    && "$RESTORE_PATH" != "$SAVEPOINT_PATH" ]]; then
  echo "RESTORE_PATH and SAVEPOINT_PATH refer to different recovery points." >&2
  exit 64
fi
environment_path="${RESTORE_PATH:-${SAVEPOINT_PATH:-}}"
if [[ -n "$argument_path" && -n "$environment_path" && "$argument_path" != "$environment_path" ]]; then
  echo "The path argument conflicts with RESTORE_PATH/SAVEPOINT_PATH." >&2
  exit 64
fi

restore_path="${argument_path:-$environment_path}"
if [[ -z "$restore_path" ]]; then
  if prometheus_checkpoint="$(discover_checkpoint_from_prometheus "$repo_root")"; then
    prometheus_restore_path="$(jq -er '.checkpointPath' <<<"$prometheus_checkpoint")"
    recovery_job_id="$(jq -er '.jobId' <<<"$prometheus_checkpoint")"
    recovery_checkpoint_id="$(jq -er '.checkpointId' <<<"$prometheus_checkpoint")"
    if checkpoint_metadata_exists "$repo_root" "$prometheus_restore_path"; then
      restore_path="$prometheus_restore_path"
      echo "Using checkpoint $recovery_checkpoint_id for job $recovery_job_id discovered from Prometheus history." >&2
    else
      echo "Ignoring Prometheus checkpoint candidate because its _metadata object is unavailable: $prometheus_restore_path" >&2
    fi
  fi

  if [[ -z "$restore_path" ]]; then
    recovery_file="$(recovery_point_file "$repo_root")"
    if [[ ! -r "$recovery_file" ]]; then
      echo "No usable checkpoint was discoverable, and the recovery record is missing: $recovery_file" >&2
      echo "Provide an explicit completed checkpoint/savepoint path; fresh state remains blocked." >&2
      exit 1
    fi

    if ! jq -e '
      type == "object"
      and .version == 1
      and .jobName == "payment-risk-job"
      and (.jobId | type == "string" and test("^[0-9a-fA-F]{32}$"))
      and (.checkpointId | type == "number" and . >= 0 and floor == .)
      and (.checkpointPath | type == "string" and length > 0)
      and (
        . as $record
        | $record.checkpointPath
        | endswith(
            "/" + $record.jobId + "/chk-" + ($record.checkpointId | tostring)
          )
      )
      and (.timestamp | type == "string" and length > 0)
    ' "$recovery_file" >/dev/null; then
      echo "Recovery point record is malformed or belongs to another job: $recovery_file" >&2
      exit 1
    fi

    recorded_restore_path="$(jq -er '.checkpointPath' "$recovery_file")"
    recovery_job_id="$(jq -er '.jobId' "$recovery_file")"
    recovery_timestamp="$(jq -er '.timestamp' "$recovery_file")"
    if ! checkpoint_metadata_exists "$repo_root" "$recorded_restore_path"; then
      echo "Recorded checkpoint _metadata is unavailable: $recorded_restore_path" >&2
      echo "Provide an independently verified checkpoint/savepoint path; fresh state remains blocked." >&2
      exit 1
    fi
    restore_path="$recorded_restore_path"
    echo "Using recorded checkpoint for job $recovery_job_id from $recovery_timestamp." >&2
  fi
fi

if [[ -z "$restore_path" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/recover-job.sh [completed-checkpoint-or-savepoint-path]
  RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover

Without an explicit path, the script discovers the latest checkpoint from
Prometheus history, then falls back to RECOVERY_POINT_FILE. Missing state fails
closed. PROMETHEUS_URL, RECOVERY_LOOKBACK_SECONDS, and
RECOVERY_METRICS_CLUSTER_NAME are configurable.
USAGE
  exit 64
fi

export RESTORE_PATH="$restore_path"
unset SAVEPOINT_PATH
exec "$repo_root/scripts/submit-job.sh"
