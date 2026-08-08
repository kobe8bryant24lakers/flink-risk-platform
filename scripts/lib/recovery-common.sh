#!/usr/bin/env bash

recovery_point_file() {
  local repo_root="$1"
  local configured_path="${RECOVERY_POINT_FILE:-}"

  if [[ -z "$configured_path" ]]; then
    printf '%s\n' "$repo_root/tmp/flink-recovery/payment-risk-job.json"
  elif [[ "$configured_path" == /* ]]; then
    printf '%s\n' "$configured_path"
  else
    printf '%s\n' "$repo_root/$configured_path"
  fi
}

discover_checkpoint_from_prometheus() {
  local repo_root="$1"
  local prometheus_url="${PROMETHEUS_URL:-http://localhost:19090}"
  local lookback_seconds="${RECOVERY_LOOKBACK_SECONDS:-604800}"
  local metrics_cluster_name="${RECOVERY_METRICS_CLUSTER_NAME:-flink_risk}"
  local metric_selector
  local query
  local response
  local candidate
  local checkpoint_base_path

  if [[ ! "$lookback_seconds" =~ ^[1-9][0-9]*$ ]]; then
    echo "RECOVERY_LOOKBACK_SECONDS must be a positive integer." >&2
    return 1
  fi
  if [[ ! "$metrics_cluster_name" =~ ^[A-Za-z0-9_.:-]+$ ]]; then
    echo "RECOVERY_METRICS_CLUSTER_NAME contains unsupported characters." >&2
    return 1
  fi
  prometheus_url="${prometheus_url%/}"

  # Select the job ID with the newest completed-checkpoint timestamp, then
  # return that job's checkpoint ID. last_over_time keeps this usable after the
  # JobGraph and its live metric series disappear.
  metric_selector="{job_name=\"payment_risk_job\",cluster_name=\"$metrics_cluster_name\"}"
  query="max by (job_id) (last_over_time("
  query+="flink_jobmanager_job_lastCompletedCheckpointId"
  query+="${metric_selector}[${lookback_seconds}s]))"
  query+=" and on (job_id) topk(1, max by (job_id) (last_over_time("
  query+="flink_jobmanager_job_lastCheckpointCompletedTimestamp"
  query+="${metric_selector}[${lookback_seconds}s])))"

  if ! response="$(
    curl --fail --silent --show-error --max-time 20 --get \
      --data-urlencode "query=$query" \
      "$prometheus_url/api/v1/query" 2>/dev/null
  )"; then
    return 1
  fi

  if ! candidate="$(
    jq -ec '
      select(.status == "success")
      | [
          .data.result[]?
          | select(.metric.job_id | type == "string" and test("^[0-9a-fA-F]{32}$"))
          | select(.value | type == "array" and length == 2)
          | {
              jobId: .metric.job_id,
              checkpointId: (.value[1] | tonumber | floor)
            }
          | select(.checkpointId >= 0)
        ]
      | first
      | select(type == "object")
    ' <<<"$response"
  )"; then
    return 1
  fi

  checkpoint_base_path="${CHECKPOINT_BASE_PATH:-}"
  if [[ -z "$checkpoint_base_path" ]]; then
    checkpoint_base_path="$(
      awk -F': ' \
        '$1 == "execution.checkpointing.dir" { print $2; exit }' \
        "$repo_root/infra/flink/conf/config.yaml"
    )"
  fi
  checkpoint_base_path="${checkpoint_base_path%/}"
  if [[ -z "$checkpoint_base_path" ]]; then
    echo "Unable to determine execution.checkpointing.dir for recovery." >&2
    return 1
  fi

  jq -c --arg checkpoint_base_path "$checkpoint_base_path" '
    . + {
      checkpointPath: (
        $checkpoint_base_path + "/" + .jobId + "/chk-" + (.checkpointId | tostring)
      )
    }
  ' <<<"$candidate"
}

checkpoint_metadata_exists() {
  local repo_root="$1"
  local checkpoint_path="$2"
  local compose_file="$repo_root/infra/docker-compose/compose.yaml"
  local bucket
  local object_key
  local metadata_object

  if [[ ! "$checkpoint_path" =~ ^s3://([^/]+)/(.+)$ ]]; then
    return 1
  fi
  bucket="${BASH_REMATCH[1]}"
  object_key="${BASH_REMATCH[2]%/}"
  if [[ ! "$bucket" =~ ^[A-Za-z0-9.-]+$ || -z "$object_key" ]]; then
    return 1
  fi
  metadata_object="$bucket/$object_key/_metadata"

  docker compose -f "$compose_file" exec -T minio sh -c '
    set -eu
    mc --config-dir /tmp/flink-risk-recovery-mc alias set \
      recovery http://localhost:9000 \
      "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
    mc --config-dir /tmp/flink-risk-recovery-mc stat "recovery/$1" >/dev/null
  ' sh "$metadata_object" >/dev/null 2>&1
}

assert_no_nonterminal_job_named() {
  local repo_root="$1"
  local job_name="$2"
  local leader_record
  local flink_rest_url
  local jobs_overview
  local conflicts

  leader_record="$("$repo_root/scripts/find-flink-leader.sh")" || {
    echo "Cannot verify existing Flink jobs because the active JobManager is unavailable." >&2
    return 1
  }
  IFS=$'\t' read -r _ flink_rest_url <<<"$leader_record"
  if [[ -z "$flink_rest_url" ]]; then
    echo "The active JobManager discovery result did not contain a REST URL." >&2
    return 1
  fi

  if ! jobs_overview="$(
    curl --fail --silent --show-error --max-time 10 \
      "$flink_rest_url/jobs/overview"
  )"; then
    echo "Cannot verify existing Flink jobs through $flink_rest_url." >&2
    return 1
  fi

  if ! conflicts="$(
    jq -ec --arg job_name "$job_name" '
      select(type == "object" and (.jobs | type == "array"))
      | [
        .jobs[]
        | select(.name == $job_name)
        | select(
            (.state // "") as $state
            | (["FINISHED", "CANCELED", "FAILED"] | index($state)) == null
          )
      ]
    ' <<<"$jobs_overview"
  )"; then
    echo "The Flink jobs overview response is not valid JSON." >&2
    return 1
  fi

  if jq -e 'length == 0' >/dev/null <<<"$conflicts"; then
    return 0
  fi

  echo "Refusing to submit another '$job_name' while a non-terminal instance exists:" >&2
  jq -r '.[] | "  jobId=\(.jid // "unknown") state=\(.state // "unknown")"' \
    <<<"$conflicts" >&2
  return 1
}
