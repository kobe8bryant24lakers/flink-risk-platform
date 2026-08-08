#!/usr/bin/env bash
set -euo pipefail

probe_rest_endpoint() {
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

probe_local_leader() {
  local service="$1"
  local rest_url="$2"
  local metrics_url="$3"
  local metrics

  if ! metrics="$(
    curl --fail --silent --show-error --max-time 3 "$metrics_url/metrics" 2>/dev/null
  )"; then
    return 1
  fi

  # In this HA topology both REST endpoints can serve/proxy cluster responses.
  # Only the elected Dispatcher exposes cluster-level JobManager metrics.
  if ! grep -q '^flink_jobmanager_numRunningJobs{' <<<"$metrics"; then
    return 1
  fi

  probe_rest_endpoint "$service" "$rest_url"
}

if [[ -n "${FLINK_REST_URL:-}" ]]; then
  if probe_rest_endpoint external "$FLINK_REST_URL"; then
    exit 0
  fi
  echo "FLINK_REST_URL does not point to the active Flink REST endpoint: $FLINK_REST_URL" >&2
  exit 1
fi

probe_local_leader \
  jobmanager http://localhost:18081 http://localhost:19249 && exit 0
probe_local_leader \
  jobmanager-standby http://localhost:18082 http://localhost:19251 && exit 0

echo "Unable to discover the active Flink JobManager REST endpoint." >&2
exit 1
