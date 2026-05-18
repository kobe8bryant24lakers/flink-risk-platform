#!/usr/bin/env bash
set -euo pipefail

mvn -q -pl apps/risk-engine -am package

docker compose -f infra/docker-compose/compose.yaml exec jobmanager \
  mkdir -p /opt/flink/usrlib

docker cp apps/risk-engine/target/risk-engine-0.1.0-SNAPSHOT.jar \
  flink-risk-jobmanager:/opt/flink/usrlib/risk-engine.jar

docker compose -f infra/docker-compose/compose.yaml exec jobmanager \
  /opt/flink/bin/flink run \
  -c com.acme.flinkrisk.engine.PaymentRiskJob \
  /opt/flink/usrlib/risk-engine.jar
