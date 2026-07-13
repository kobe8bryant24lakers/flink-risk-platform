# Monitoring

## Runtime Images

The Flink services use `flink-risk:2.2.1-java17`, built from
`apache/flink:2.2.1-scala_2.12-java17`. The custom image adds only
`flink-metrics-prometheus-2.2.1.jar`. Its Maven Central artifact is pinned by
SHA-256 in `infra/flink/Dockerfile`; a version or checksum change must be
reviewed together with the Flink upgrade.

Prometheus uses `prom/prometheus:v3.13.0`, the pinned LTS selected for this
deployment. Optional Grafana uses `grafana/grafana:13.1.0`. Do not replace these
tags with `latest` in a production deployment.

## Endpoints

| Component | Local URL | Purpose |
| --- | --- | --- |
| Prometheus | `http://localhost:19090` | Queries, targets, and alert rules |
| Grafana | `http://localhost:13000` | Provisioned Flink dashboard |
| JobManager 1 metrics | `http://localhost:19249/metrics` | Direct reporter diagnostics |
| JobManager 2 metrics | `http://localhost:19251/metrics` | Direct reporter diagnostics |
| TaskManager metrics | `http://localhost:19250/metrics` | Direct reporter diagnostics |

Prometheus scrapes container-network endpoints instead of host ports:
`jobmanager:9249`, `jobmanager-standby:9249`, and `taskmanager:9249`.
Prometheus starts with `make local-up`; Grafana starts with
`make observability-up`.

## Configuration Ownership

- `infra/flink/conf/config.yaml` enables and configures the Flink Reporter.
- `infra/prometheus/prometheus.yml` owns scrape intervals and targets.
- `infra/prometheus/rules/flink-alerts.yml` owns recording and alert rules.
- `infra/grafana/provisioning/` owns immutable data source and dashboard loading.
- `infra/grafana/dashboards/` owns version-controlled dashboards.

Run `make infra-verify` after monitoring changes. It validates Compose,
Prometheus configuration and rules, and dashboard JSON.

## Production Boundary

This Compose topology validates metric generation and collection, but its
single Prometheus and optional single Grafana are not highly available. A
production environment must run monitoring outside the Flink failure domain,
persist and back up time-series and dashboard state, protect both UIs with TLS
and authentication, configure Alertmanager receivers, and test notifications.
Keep at least one external dead-man alert so loss of the monitoring stack itself
is visible.
