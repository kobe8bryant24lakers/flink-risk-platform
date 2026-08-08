#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"

docker compose -f "$compose_file" ps \
  zookeeper-1 zookeeper-2 zookeeper-3 \
  jobmanager jobmanager-standby taskmanager

leader_record="$("$repo_root/scripts/find-flink-leader.sh")"
IFS=$'\t' read -r leader_service leader_url <<<"$leader_record"
printf '\nActive JobManager: %s (%s)\n' "$leader_service" "$leader_url"

curl --fail --silent --show-error "$leader_url/overview" | jq '{
  flink_version: .["flink-version"],
  taskmanagers,
  slots_total: .["slots-total"],
  slots_available: .["slots-available"],
  jobs_running: .["jobs-running"],
  jobs_failed: .["jobs-failed"]
}'
