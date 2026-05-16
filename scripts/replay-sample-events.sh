#!/usr/bin/env bash
set -euo pipefail

while IFS= read -r event; do
  printf '%s\n' "$event" | docker compose -f infra/docker-compose/compose.yaml exec -T kafka \
    /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic payment-events
done < data/sample-events/payments.ndjson
