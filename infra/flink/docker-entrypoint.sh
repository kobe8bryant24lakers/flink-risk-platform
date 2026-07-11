#!/usr/bin/env bash
set -euo pipefail

config_source="/opt/flink/config.yaml.source"
config_target="/opt/flink/conf/config.yaml"

if [[ ! -r "$config_source" ]]; then
  echo "Flink configuration source is not readable: $config_source" >&2
  exit 1
fi

cp "$config_source" "$config_target"
exec /docker-entrypoint.sh "$@"
