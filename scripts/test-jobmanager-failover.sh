#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"
job_id="${1:-${JOB_ID:-}}"
failover_timeout_seconds="${FAILOVER_TIMEOUT_SECONDS:-120}"

if [[ -z "$job_id" || "${CONFIRM_HA_DRILL:-}" != "true" ]]; then
  cat >&2 <<'USAGE'
Usage:
  CONFIRM_HA_DRILL=true ./scripts/test-jobmanager-failover.sh <job-id>
  CONFIRM_HA_DRILL=true JOB_ID=<job-id> make ha-drill

The drill stops the active JobManager, verifies that the standby restores the
RUNNING job from HA/checkpoint state, and then starts the stopped JobManager.
USAGE
  exit 64
fi

if [[ ! "$failover_timeout_seconds" =~ ^[1-9][0-9]*$ ]]; then
  echo "FAILOVER_TIMEOUT_SECONDS must be a positive integer." >&2
  exit 64
fi

for service in jobmanager jobmanager-standby; do
  if [[ -z "$(docker compose -f "$compose_file" ps --status running -q "$service")" ]]; then
    echo "Both JobManagers must be running before the HA drill; $service is unavailable." >&2
    exit 1
  fi
done

leader_record="$("$repo_root/scripts/find-flink-leader.sh")"
IFS=$'\t' read -r leader_service leader_url <<<"$leader_record"
if [[ "$leader_service" == "external" ]]; then
  echo "The HA drill requires the default local JobManager endpoints." >&2
  exit 1
fi

job_state="$(curl --fail --silent --show-error "$leader_url/jobs/$job_id" | jq -r '.state')"
if [[ "$job_state" != "RUNNING" ]]; then
  echo "Job $job_id must be RUNNING before the HA drill; current state is $job_state." >&2
  exit 1
fi

checkpoint_before="$("$repo_root/scripts/latest-checkpoint.sh" "$job_id")" || {
  echo "No completed checkpoint is available. Wait for one before the HA drill." >&2
  exit 1
}
if [[ ! "$checkpoint_before" =~ /chk-([0-9]+)$ ]]; then
  echo "Unable to parse checkpoint ID from: $checkpoint_before" >&2
  exit 1
fi
checkpoint_before_id="${BASH_REMATCH[1]}"

stopped_service="$leader_service"
restore_stopped_jobmanager() {
  local exit_code=$?
  trap - EXIT
  if [[ -n "$stopped_service" ]]; then
    docker compose -f "$compose_file" start "$stopped_service" >/dev/null || true
  fi
  exit "$exit_code"
}
trap restore_stopped_jobmanager EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'Stopping active JobManager %s; checkpoint before drill: %s\n' \
  "$leader_service" "$checkpoint_before"
docker compose -f "$compose_file" stop "$leader_service"

deadline=$((SECONDS + failover_timeout_seconds))
new_leader_service=""
new_leader_url=""
restored_checkpoint_id=""
completed_at_recovery_id=""
while (( SECONDS < deadline )); do
  if leader_record="$("$repo_root/scripts/find-flink-leader.sh" 2>/dev/null)"; then
    IFS=$'\t' read -r candidate_service candidate_url <<<"$leader_record"
    if [[ "$candidate_service" != "$leader_service" ]]; then
      candidate_state="$(
        curl --fail --silent --show-error --max-time 3 \
          "$candidate_url/jobs/$job_id" 2>/dev/null | jq -r '.state // empty' || true
      )"
      candidate_checkpoint_payload="$(
        curl --fail --silent --show-error --max-time 3 \
          "$candidate_url/jobs/$job_id/checkpoints" 2>/dev/null || true
      )"
      candidate_restored_checkpoint_id="$(
        jq -r '.latest.restored.id // empty' \
          <<<"$candidate_checkpoint_payload" 2>/dev/null || true
      )"
      candidate_completed_checkpoint_id="$(
        jq -r '.latest.completed.id // empty' \
          <<<"$candidate_checkpoint_payload" 2>/dev/null || true
      )"
      if [[ "$candidate_state" == "RUNNING" \
          && "$candidate_restored_checkpoint_id" =~ ^[0-9]+$ \
          && "$candidate_completed_checkpoint_id" =~ ^[0-9]+$ ]] \
          && (( candidate_restored_checkpoint_id >= checkpoint_before_id )); then
        new_leader_service="$candidate_service"
        new_leader_url="$candidate_url"
        restored_checkpoint_id="$candidate_restored_checkpoint_id"
        completed_at_recovery_id="$candidate_completed_checkpoint_id"
        break
      fi
    fi
  fi
  sleep 5
done

if [[ -z "$new_leader_service" ]]; then
  echo "Standby JobManager did not restore job $job_id from checkpoint $checkpoint_before_id or newer within ${failover_timeout_seconds}s." >&2
  exit 1
fi

checkpoint_after=""
checkpoint_deadline=$((SECONDS + failover_timeout_seconds))
while (( SECONDS < checkpoint_deadline )); do
  candidate_checkpoint="$(
    FLINK_REST_URL="$new_leader_url" \
      "$repo_root/scripts/latest-checkpoint.sh" "$job_id" 2>/dev/null || true
  )"
  if [[ "$candidate_checkpoint" =~ /chk-([0-9]+)$ ]]; then
    candidate_checkpoint_id="${BASH_REMATCH[1]}"
    if (( candidate_checkpoint_id > completed_at_recovery_id )); then
      checkpoint_after="$candidate_checkpoint"
      break
    fi
  fi
  sleep 5
done

if [[ -z "$checkpoint_after" ]]; then
  echo "Job recovered, but no new checkpoint completed within ${failover_timeout_seconds}s." >&2
  exit 1
fi

printf 'Failover succeeded: %s is leader, job %s restored checkpoint %s and completed checkpoint %s\n' \
  "$new_leader_service" "$job_id" "$restored_checkpoint_id" "$checkpoint_after"

docker compose -f "$compose_file" up -d --wait --wait-timeout 90 \
  "$stopped_service" >/dev/null
stopped_service=""
trap - EXIT INT TERM
echo "The stopped JobManager has been started and will rejoin as standby."
