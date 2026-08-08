#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/recovery-common.sh
source "$repo_root/scripts/lib/recovery-common.sh"

compose_file="$repo_root/infra/docker-compose/compose.yaml"
cd "$repo_root"

if [[ -n "${FLINK_REST_URL:-}" ]]; then
  echo "FLINK_REST_URL is not accepted for local submission because checks and submission must target the same Compose cluster." >&2
  exit 64
fi

restore_path="${RESTORE_PATH:-}"
savepoint_path="${SAVEPOINT_PATH:-}"
if [[ -n "$restore_path" && -n "$savepoint_path" && "$restore_path" != "$savepoint_path" ]]; then
  echo "RESTORE_PATH and SAVEPOINT_PATH refer to different recovery points." >&2
  exit 64
fi
restore_path="${restore_path:-$savepoint_path}"

if [[ -z "$restore_path" ]]; then
  if [[ "${ALLOW_FRESH_START:-false}" != "true" ]]; then
    cat >&2 <<'ERROR'
Refusing to start payment-risk-job without state.
Use recover-job.sh (which discovers a recovery point), set RESTORE_PATH, or
explicitly acknowledge state loss with ALLOW_FRESH_START=true.
ERROR
    exit 1
  fi
  echo "ALLOW_FRESH_START=true: submitting payment-risk-job without restored state." >&2
fi

submission_lock_dir="${SUBMISSION_LOCK_DIR:-/tmp/flink-risk-payment-risk-job.submit.lock}"
if [[ "$submission_lock_dir" != /* ]]; then
  submission_lock_dir="$repo_root/$submission_lock_dir"
fi
mkdir -p "$(dirname "$submission_lock_dir")"
if ! mkdir "$submission_lock_dir" 2>/dev/null; then
  echo "Another local payment-risk-job submission is in progress (lock: $submission_lock_dir)." >&2
  echo "If no submission process exists, remove the stale empty lock directory manually." >&2
  exit 1
fi
release_submission_lock() {
  rmdir "$submission_lock_dir" 2>/dev/null || true
}
trap release_submission_lock EXIT
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

# Check both before the build and immediately before submission. The second check
# narrows the race window if another operator submits the job during packaging.
assert_no_nonterminal_job_named "$repo_root" "payment-risk-job"

mvn -q -pl apps/risk-engine -am clean package

jobmanager_service="$("$repo_root/scripts/select-running-jobmanager.sh")"
jobmanager_container="$(
  docker compose -f "$compose_file" ps --status running -q "$jobmanager_service"
)"

docker compose -f "$compose_file" exec -T "$jobmanager_service" \
  mkdir -p /opt/flink/usrlib

docker cp apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar \
  "$jobmanager_container:/opt/flink/usrlib/risk-engine.jar"

flink_run=(/opt/flink/bin/flink run -d)
if [[ -n "$restore_path" ]]; then
  flink_run+=(-s "$restore_path")
fi
flink_run+=(
  -c com.acme.flinkrisk.engine.PaymentRiskJob
  /opt/flink/usrlib/risk-engine.jar
)

assert_no_nonterminal_job_named "$repo_root" "payment-risk-job"

docker compose -f "$compose_file" exec -T "$jobmanager_service" \
  "${flink_run[@]}"
