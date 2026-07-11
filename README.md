# Flink Risk Platform

A production-style Java project for learning Apache Flink end to end through a real-time payment risk and fraud detection system.

## First Vertical Slice

The first runnable slice reads payment events from Kafka, evaluates account-level velocity and large-amount rules in Flink, and writes risk decisions to Kafka.

## Requirements

- Java 17+
- Maven 3.9+
- Docker
- Docker Compose
- jq
- At least 14 GB assigned to the Docker runtime for the 50 QPS HA profile

## Quick Start

```bash
make test
make package
make local-up
make topics
make submit
make replay
```

Find the elected JobManager and its UI URL:

```bash
make ha-status
```

The two JobManager endpoints are http://localhost:18081 and
http://localhost:18082. Only the elected leader serves the active Flink UI.

Open the MinIO console at http://localhost:19001 with `minioadmin` / `minioadmin`.
Flink checkpoints and savepoints use the `flink-risk` bucket:

- `s3://flink-risk/checkpoints`
- `s3://flink-risk/savepoints`
- `s3://flink-risk/ha`

Read decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --consumer-property isolation.level=read_committed \
  --from-beginning
```

Trigger a savepoint for a running job:

```bash
JOB_ID=<job-id> make savepoint
```

Stop with a final drained savepoint:

```bash
JOB_ID=<job-id> make stop
```

Restore a new job from a savepoint:

```bash
RESTORE_PATH=s3://flink-risk/savepoints/<savepoint> make submit
```

Normal JobManager failure is recovered automatically by the standby. Record a
checkpoint or perform an explicit emergency restore with:

```bash
JOB_ID=<job-id> make recovery-point
RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover
```

Run the controlled JobManager failover drill only against a running job with a
completed checkpoint:

```bash
CONFIRM_HA_DRILL=true JOB_ID=<job-id> make ha-drill
```

Stop local services:

```bash
make local-down
```

## Modules

- `libs/risk-domain`: event and decision models plus JSON helpers
- `libs/risk-rules`: pure risk scoring rules
- `libs/risk-testkit`: shared test fixtures
- `apps/risk-engine`: deployable Flink job
- `infra/flink/conf/config.yaml`: Flink runtime reliability configuration
- `infra/flink/risk-engine.properties`: job and Kafka configuration

## Documentation

- `docs/00-architecture.md`
- `docs/01-local-development.md`
- `docs/02-flink-api-walkthrough.md`
- `docs/03-oom-recovery-runbook.md`
- `docs/superpowers/specs/2026-05-15-flink-risk-platform-design.md`
