# Flink Risk Platform

A production-style Java project for learning Apache Flink end to end through a real-time payment risk and fraud detection system.

## First Vertical Slice

The first runnable slice reads payment events from Kafka, evaluates account-level velocity and large-amount rules in Flink, and writes risk decisions to Kafka.

## Requirements

- Java 21
- Maven 3.9+
- Docker
- Docker Compose

## Quick Start

```bash
make test
make package
make local-up
make topics
make submit
make replay
```

Open the Flink UI at http://localhost:18081.

Open the MinIO console at http://localhost:19001 with `minioadmin` / `minioadmin`.
Flink checkpoints and savepoints use the `flink-risk` bucket:

- `s3://flink-risk/checkpoints`
- `s3://flink-risk/savepoints`

Read decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --from-beginning
```

Trigger a savepoint for a running job:

```bash
JOB_ID=<job-id> make savepoint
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

## Documentation

- `docs/00-architecture.md`
- `docs/01-local-development.md`
- `docs/02-flink-api-walkthrough.md`
- `docs/superpowers/specs/2026-05-15-flink-risk-platform-design.md`
