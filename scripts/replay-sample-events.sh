#!/usr/bin/env bash
set -euo pipefail

while IFS= read -r event; do
  account_id="$(printf '%s' "$event" | jq -er '.accountId | select(type == "string" and length > 0)')"
  printf '%s|%s\n' "$account_id" "$event" | \
    docker compose -f infra/docker-compose/compose.yaml exec -T kafka \
      /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 \
      --topic payment-events \
      --property parse.key=true \
      --property 'key.separator=|'
done < data/sample-events/payments.ndjson
