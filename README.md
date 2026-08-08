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
ALLOW_FRESH_START=true make submit
make replay
```

`ALLOW_FRESH_START=true` is required only when intentionally creating the job
without restored state. Submission otherwise fails closed: it requires a
checkpoint/savepoint path and refuses to create another non-terminal
`payment-risk-job`.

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

Normal JobManager process failure is recovered automatically by the standby
while the HA JobGraph still exists. Before maintenance, record the latest
completed checkpoint:

```bash
JOB_ID=<job-id> make recovery-point
```

Besides printing the S3 path, this command atomically records it in
`tmp/flink-recovery/payment-risk-job.json` by default. The record is a fallback
pointer to a rolling checkpoint, not a copy; create a savepoint for a durable
planned-maintenance anchor. If a globally terminal job has been removed from HA
metadata, a checkpoint alone cannot recreate its JobGraph; resubmit statefully:

```bash
make recover
```

`make recover` first finds the most recently observed completed checkpoint in
the last seven days of Prometheus history, verifies its `_metadata` in MinIO,
then validates and falls back to the local record. Use
`RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover` to
override both. `PROMETHEUS_URL`, `RECOVERY_LOOKBACK_SECONDS`, and
`RECOVERY_METRICS_CLUSTER_NAME` select the history source;
`RECOVERY_POINT_FILE` is configurable for the fallback. Recovery and submission
both refuse to proceed when a non-terminal job with the same name already
exists, and a host-level atomic lock serializes scripted submissions to prevent
concurrent duplicate processing.

Run the controlled JobManager failover drill only against a running job with a
completed checkpoint:

```bash
CONFIRM_HA_DRILL=true JOB_ID=<job-id> make ha-drill
```

Run the controlled TaskManager process-exit drill with the same prerequisites:

```bash
CONFIRM_TM_DRILL=true JOB_ID=<job-id> make tm-drill
```

It verifies Docker process restart, restoration of the same job from at least
the pre-drill checkpoint, and completion of a new checkpoint. It sends SIGTERM
inside the container and does not claim to reproduce OOM/exit-137 timing.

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
