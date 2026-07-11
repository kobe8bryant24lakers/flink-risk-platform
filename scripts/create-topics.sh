#!/usr/bin/env bash
set -euo pipefail

topics=(
  payment-events
  risk-decisions
  payment-events-dlq
  payment-events-late
  payment-events-duplicate
)

for topic in "${topics[@]}"; do
  docker compose -f infra/docker-compose/compose.yaml exec kafka \
    /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --create --if-not-exists --topic "$topic" --partitions 3 --replication-factor 1
done
