#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/recovery-common.sh
source "$repo_root/scripts/lib/recovery-common.sh"

job_id="${1:-${JOB_ID:-}}"

if [[ -z "$job_id" ]]; then
  cat >&2 <<'USAGE'
Usage:
  ./scripts/latest-checkpoint.sh <job-id>
  JOB_ID=<job-id> make recovery-point

Optional:
  FLINK_REST_URL=http://localhost:18081
  RECOVERY_POINT_FILE=tmp/flink-recovery/payment-risk-job.json
USAGE
  exit 64
fi

leader_record="$("$repo_root/scripts/find-flink-leader.sh")"
IFS=$'\t' read -r _ flink_rest_url <<<"$leader_record"

job_response="$(
  curl --fail --silent --show-error --max-time 10 \
    "$flink_rest_url/jobs/$job_id"
)"
if ! jq -e '
  type == "object"
  and .name == "payment-risk-job"
' >/dev/null <<<"$job_response"; then
  actual_job_name="$(jq -r '.name // "unknown"' <<<"$job_response" 2>/dev/null || true)"
  echo "Refusing to record checkpoint for unexpected job '$actual_job_name' ($job_id)." >&2
  exit 1
fi

checkpoint_response="$(
  curl --fail --silent --show-error --max-time 10 \
    "$flink_rest_url/jobs/$job_id/checkpoints"
)"

if ! checkpoint="$(
  jq -ec '
    .latest.completed
    | select(type == "object")
    | select(.status == "COMPLETED")
    | select(.id | type == "number" and . >= 0)
    | select(.external_path | type == "string" and length > 0)
    | {
        checkpointId: (.id | floor),
        checkpointPath: .external_path,
        completedAtEpochMs: (.latest_ack_timestamp // .trigger_timestamp // null)
      }
  ' <<<"$checkpoint_response"
)"; then
  echo "No completed checkpoint with an external path exists for job $job_id." >&2
  exit 1
fi

recovery_file="$(recovery_point_file "$repo_root")"
recovery_dir="$(dirname "$recovery_file")"
umask 077
mkdir -p "$recovery_dir"

temporary_file="$(mktemp "$recovery_dir/.payment-risk-job.XXXXXX")"
cleanup() {
  if [[ -n "${temporary_file:-}" && -e "$temporary_file" ]]; then
    rm -f "$temporary_file"
  fi
}
trap cleanup EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

recorded_at="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
jq -n \
  --arg job_name "payment-risk-job" \
  --arg job_id "$job_id" \
  --arg timestamp "$recorded_at" \
  --argjson checkpoint "$checkpoint" \
  '{
    version: 1,
    jobName: $job_name,
    jobId: $job_id,
    checkpointId: $checkpoint.checkpointId,
    checkpointPath: $checkpoint.checkpointPath,
    checkpointCompletedAtEpochMs: $checkpoint.completedAtEpochMs,
    timestamp: $timestamp
  }' >"$temporary_file"
chmod 600 "$temporary_file"
mv -f "$temporary_file" "$recovery_file"
temporary_file=""
trap - EXIT HUP INT TERM

jq -r '.checkpointPath' <<<"$checkpoint"
