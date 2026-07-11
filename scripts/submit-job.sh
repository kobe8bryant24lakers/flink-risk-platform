#!/usr/bin/env bash
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
compose_file="$repo_root/infra/docker-compose/compose.yaml"
cd "$repo_root"

mvn -q -pl apps/risk-engine -am clean package

jobmanager_service="$($repo_root/scripts/select-running-jobmanager.sh)"
jobmanager_container="$(
  docker compose -f "$compose_file" ps --status running -q "$jobmanager_service"
)"

docker compose -f "$compose_file" exec -T "$jobmanager_service" \
  mkdir -p /opt/flink/usrlib

docker cp apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar \
  "$jobmanager_container:/opt/flink/usrlib/risk-engine.jar"

restore_args=()
restore_path="${RESTORE_PATH:-${SAVEPOINT_PATH:-}}"
if [[ -n "$restore_path" ]]; then
  restore_args=(-s "$restore_path")
fi

docker compose -f "$compose_file" exec -T "$jobmanager_service" \
  /opt/flink/bin/flink run -d \
  "${restore_args[@]}" \
  -c com.acme.flinkrisk.engine.PaymentRiskJob \
  /opt/flink/usrlib/risk-engine.jar
