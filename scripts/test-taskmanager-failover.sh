#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"
job_id="${1:-${JOB_ID:-}}"
recovery_timeout_seconds="${TM_RECOVERY_TIMEOUT_SECONDS:-${FAILOVER_TIMEOUT_SECONDS:-180}}"
taskmanager_start_timeout_seconds="${TASKMANAGER_START_TIMEOUT_SECONDS:-90}"
poll_interval_seconds=5

if [[ -z "$job_id" || "${CONFIRM_TM_DRILL:-}" != "true" ]]; then
  cat >&2 <<'USAGE'
Usage:
  CONFIRM_TM_DRILL=true ./scripts/test-taskmanager-failover.sh <job-id>
  CONFIRM_TM_DRILL=true JOB_ID=<job-id> make tm-drill

The drill terminates PID 1 inside the local TaskManager container so Docker's
restart policy handles a real process exit. It does not allocate memory or
induce an unsafe OOM. It verifies that the same RUNNING Flink job restores from
a checkpoint no older than the pre-drill checkpoint and that a new checkpoint
then completes. The TaskManager is brought back on every exit path.

Optional:
  TM_RECOVERY_TIMEOUT_SECONDS=180
  TASKMANAGER_START_TIMEOUT_SECONDS=90
USAGE
  exit 64
fi

if [[ ! "$recovery_timeout_seconds" =~ ^[1-9][0-9]*$ ]]; then
  echo "TM_RECOVERY_TIMEOUT_SECONDS must be a positive integer." >&2
  exit 64
fi

if [[ ! "$taskmanager_start_timeout_seconds" =~ ^[1-9][0-9]*$ ]]; then
  echo "TASKMANAGER_START_TIMEOUT_SECONDS must be a positive integer." >&2
  exit 64
fi

taskmanager_container_before="$(
  docker compose -f "$compose_file" ps --status running -q taskmanager
)"
taskmanager_container_before="${taskmanager_container_before//[[:space:]]/}"
if [[ -z "$taskmanager_container_before" ]]; then
  echo "The TaskManager must be running before the recovery drill." >&2
  exit 1
fi

taskmanager_health_before="$(
  docker inspect --format \
    '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
    "$taskmanager_container_before"
)"
if [[ "$taskmanager_health_before" != "healthy" && "$taskmanager_health_before" != "running" ]]; then
  echo "The TaskManager must be healthy before the recovery drill; current state is $taskmanager_health_before." >&2
  exit 1
fi

leader_record="$("$repo_root/scripts/find-flink-leader.sh")"
IFS=$'\t' read -r _ leader_url <<<"$leader_record"

job_state="$(
  curl --fail --silent --show-error --max-time 5 \
    "$leader_url/jobs/$job_id" | jq -r '.state // empty'
)"
if [[ "$job_state" != "RUNNING" ]]; then
  echo "Job $job_id must be RUNNING before the TaskManager drill; current state is ${job_state:-unknown}." >&2
  exit 1
fi

registered_taskmanagers_before="$(
  curl --fail --silent --show-error --max-time 5 \
    "$leader_url/taskmanagers" | jq -er '.taskmanagers | length'
)"
if (( registered_taskmanagers_before < 1 )); then
  echo "No TaskManager is registered with the active JobManager." >&2
  exit 1
fi

checkpoint_before_payload="$(
  curl --fail --silent --show-error --max-time 5 \
    "$leader_url/jobs/$job_id/checkpoints"
)"
checkpoint_before_id="$(
  jq -er '
    .latest.completed
    | select(.status == "COMPLETED")
    | .id
    | select(type == "number" and . >= 0)
    | floor
  ' <<<"$checkpoint_before_payload"
)" || {
  echo "No successful checkpoint is available. Wait for one before the TaskManager drill." >&2
  exit 1
}
checkpoint_before_path="$(
  jq -er '
    .latest.completed.external_path
    | select(type == "string" and length > 0)
  ' <<<"$checkpoint_before_payload"
)" || {
  echo "The latest successful checkpoint has no external recovery path." >&2
  exit 1
}

restart_count_before="$(
  docker inspect --format '{{.RestartCount}}' "$taskmanager_container_before"
)"
if [[ ! "$restart_count_before" =~ ^[0-9]+$ ]]; then
  echo "Unable to read the TaskManager container restart count." >&2
  exit 1
fi

drill_started=false

ensure_taskmanager_running() {
  docker compose -f "$compose_file" up -d --wait \
    --wait-timeout "$taskmanager_start_timeout_seconds" taskmanager >/dev/null
}

restore_taskmanager_on_exit() {
  local exit_code=$?
  trap - EXIT

  if [[ "$drill_started" == "true" ]]; then
    echo "Ensuring the TaskManager is running before leaving the drill." >&2
    if ensure_taskmanager_running; then
      echo "The TaskManager is running and healthy." >&2
    else
      echo "Failed to restore a healthy TaskManager; manual intervention is required." >&2
      exit_code=1
    fi
  fi

  exit "$exit_code"
}
trap restore_taskmanager_on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

printf 'Killing TaskManager %s; checkpoint before drill: %s (%s)\n' \
  "$taskmanager_container_before" "$checkpoint_before_id" "$checkpoint_before_path"
drill_started=true
# Killing the container with `docker kill` is intentionally avoided: Docker can
# treat an explicit host-side stop as manual and suppress the restart policy.
# TERM is sent from inside the PID namespace so Docker observes PID 1 exiting
# and applies the restart policy. The JVM may run shutdown hooks, so this is a
# process-exit drill rather than a claim that OOM/exit-137 timing is identical.
# The exec connection may return non-zero as PID 1 disappears.
docker compose -f "$compose_file" exec -T taskmanager \
  sh -c 'kill -TERM 1' >/dev/null 2>&1 || true

restart_deadline=$((SECONDS + recovery_timeout_seconds))
taskmanager_container_after=""
restart_count_after=""
while (( SECONDS < restart_deadline )); do
  candidate_container="$(
    docker compose -f "$compose_file" ps --status running -q taskmanager 2>/dev/null || true
  )"
  candidate_container="${candidate_container//[[:space:]]/}"

  if [[ -n "$candidate_container" ]]; then
    candidate_health="$(
      docker inspect --format \
        '{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}' \
        "$candidate_container" 2>/dev/null || true
    )"
    candidate_restart_count="$(
      docker inspect --format '{{.RestartCount}}' "$candidate_container" 2>/dev/null || true
    )"

    if [[ "$candidate_health" == "healthy" || "$candidate_health" == "running" ]]; then
      if [[ "$candidate_container" != "$taskmanager_container_before" ]] \
          || { [[ "$candidate_restart_count" =~ ^[0-9]+$ ]] \
            && (( candidate_restart_count > restart_count_before )); }; then
        taskmanager_container_after="$candidate_container"
        restart_count_after="$candidate_restart_count"
        break
      fi
    fi
  fi

  sleep "$poll_interval_seconds"
done

if [[ -z "$taskmanager_container_after" ]]; then
  echo "The TaskManager did not restart automatically within ${recovery_timeout_seconds}s." >&2
  exit 1
fi

printf 'TaskManager restarted: container=%s, restart-count=%s\n' \
  "$taskmanager_container_after" "${restart_count_after:-unknown}"

recovery_deadline=$((SECONDS + recovery_timeout_seconds))
recovered_leader_url=""
restored_checkpoint_id=""
completed_at_recovery_id=""
last_job_state="unknown"
last_restored_checkpoint_id="none"
while (( SECONDS < recovery_deadline )); do
  if leader_record="$("$repo_root/scripts/find-flink-leader.sh" 2>/dev/null)"; then
    IFS=$'\t' read -r _ candidate_leader_url <<<"$leader_record"
    candidate_job_state="$(
      curl --fail --silent --show-error --max-time 3 \
        "$candidate_leader_url/jobs/$job_id" 2>/dev/null \
        | jq -r '.state // empty' || true
    )"
    last_job_state="${candidate_job_state:-unknown}"

    candidate_checkpoint_payload="$(
      curl --fail --silent --show-error --max-time 3 \
        "$candidate_leader_url/jobs/$job_id/checkpoints" 2>/dev/null || true
    )"
    candidate_restored_checkpoint_id="$(
      jq -r '.latest.restored.id // empty' \
        <<<"$candidate_checkpoint_payload" 2>/dev/null || true
    )"
    candidate_completed_checkpoint_id="$(
      jq -r '.latest.completed.id // empty' \
        <<<"$candidate_checkpoint_payload" 2>/dev/null || true
    )"
    candidate_registered_taskmanagers="$(
      curl --fail --silent --show-error --max-time 3 \
        "$candidate_leader_url/taskmanagers" 2>/dev/null \
        | jq -r '.taskmanagers | length' || true
    )"

    if [[ -n "$candidate_restored_checkpoint_id" ]]; then
      last_restored_checkpoint_id="$candidate_restored_checkpoint_id"
    fi

    if [[ "$candidate_job_state" == "RUNNING" \
        && "$candidate_restored_checkpoint_id" =~ ^[0-9]+$ \
        && "$candidate_completed_checkpoint_id" =~ ^[0-9]+$ \
        && "$candidate_registered_taskmanagers" =~ ^[1-9][0-9]*$ ]] \
        && (( candidate_restored_checkpoint_id >= checkpoint_before_id )); then
      recovered_leader_url="$candidate_leader_url"
      restored_checkpoint_id="$candidate_restored_checkpoint_id"
      completed_at_recovery_id="$candidate_completed_checkpoint_id"
      break
    fi
  fi

  sleep "$poll_interval_seconds"
done

if [[ -z "$recovered_leader_url" ]]; then
  printf 'Job %s did not return to RUNNING with a restored checkpoint >= %s within %ss; last state=%s, last restored checkpoint=%s.\n' \
    "$job_id" "$checkpoint_before_id" "$recovery_timeout_seconds" \
    "$last_job_state" "$last_restored_checkpoint_id" >&2
  exit 1
fi

printf 'Job %s is RUNNING and restored checkpoint %s (pre-drill checkpoint %s).\n' \
  "$job_id" "$restored_checkpoint_id" "$checkpoint_before_id"

checkpoint_deadline=$((SECONDS + recovery_timeout_seconds))
checkpoint_after_id=""
checkpoint_after_path=""
while (( SECONDS < checkpoint_deadline )); do
  if leader_record="$("$repo_root/scripts/find-flink-leader.sh" 2>/dev/null)"; then
    IFS=$'\t' read -r _ candidate_leader_url <<<"$leader_record"
    candidate_job_state="$(
      curl --fail --silent --show-error --max-time 3 \
        "$candidate_leader_url/jobs/$job_id" 2>/dev/null \
        | jq -r '.state // empty' || true
    )"
    candidate_checkpoint_payload="$(
      curl --fail --silent --show-error --max-time 3 \
        "$candidate_leader_url/jobs/$job_id/checkpoints" 2>/dev/null || true
    )"
    candidate_completed_checkpoint_id="$(
      jq -r '.latest.completed.id // empty' \
        <<<"$candidate_checkpoint_payload" 2>/dev/null || true
    )"
    candidate_completed_checkpoint_path="$(
      jq -r '.latest.completed.external_path // empty' \
        <<<"$candidate_checkpoint_payload" 2>/dev/null || true
    )"

    if [[ "$candidate_job_state" == "RUNNING" \
        && "$candidate_completed_checkpoint_id" =~ ^[0-9]+$ \
        && -n "$candidate_completed_checkpoint_path" ]] \
        && (( candidate_completed_checkpoint_id > completed_at_recovery_id )); then
      checkpoint_after_id="$candidate_completed_checkpoint_id"
      checkpoint_after_path="$candidate_completed_checkpoint_path"
      break
    fi
  fi

  sleep "$poll_interval_seconds"
done

if [[ -z "$checkpoint_after_id" ]]; then
  echo "Job recovered, but no new successful checkpoint completed within ${recovery_timeout_seconds}s." >&2
  exit 1
fi

if ! ensure_taskmanager_running; then
  echo "The recovery checks passed, but the TaskManager did not remain healthy." >&2
  exit 1
fi

drill_started=false
trap - EXIT INT TERM
printf 'TaskManager recovery succeeded: job=%s, restored-checkpoint=%s, new-checkpoint=%s (%s)\n' \
  "$job_id" "$restored_checkpoint_id" "$checkpoint_after_id" "$checkpoint_after_path"
