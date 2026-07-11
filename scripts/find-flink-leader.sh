#!/usr/bin/env bash
set -euo pipefail

probe_leader() {
  local service="$1"
  local url="$2"
  local overview

  if overview="$(curl --fail --silent --show-error --max-time 3 "$url/overview" 2>/dev/null)" \
      && jq -e 'type == "object" and has("flink-version")' >/dev/null <<<"$overview"; then
    printf '%s\t%s\n' "$service" "$url"
    return 0
  fi
  return 1
}

if [[ -n "${FLINK_REST_URL:-}" ]]; then
  if probe_leader external "$FLINK_REST_URL"; then
    exit 0
  fi
  echo "FLINK_REST_URL does not point to the active Flink REST endpoint: $FLINK_REST_URL" >&2
  exit 1
fi

probe_leader jobmanager http://localhost:18081 && exit 0
probe_leader jobmanager-standby http://localhost:18082 && exit 0

echo "Unable to discover the active Flink JobManager REST endpoint." >&2
exit 1
