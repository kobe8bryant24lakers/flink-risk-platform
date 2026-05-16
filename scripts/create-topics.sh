#!/usr/bin/env bash
set -euo pipefail

docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic payment-events --partitions 3 --replication-factor 1

docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic risk-decisions --partitions 3 --replication-factor 1
