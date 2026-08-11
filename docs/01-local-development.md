# Local Development

Run verification and build the deployable JAR:

```bash
make verify
make package
```

Start the services, create all Kafka topics, submit the job, and replay events:

```bash
make local-up
make topics
ALLOW_FRESH_START=true make submit
make replay
```

The explicit `ALLOW_FRESH_START=true` acknowledgement is required only for an
intentional first start with empty Flink state. A normal submission without a
restore path fails closed, and the submission script refuses to create a second
non-terminal `payment-risk-job`.

Run `make ha-status` to print the elected JobManager and active Flink UI URL.
The candidates are `http://localhost:18081` and `http://localhost:18082`.
The MinIO console is at `http://localhost:19001`; local credentials default to
`minioadmin` / `minioadmin`. Override them with `MINIO_ROOT_USER` and
`MINIO_ROOT_PASSWORD`.

Prometheus starts with the base stack at `http://localhost:19090`. Start the
optional Grafana profile with `make observability-up`, then open
`http://localhost:13000`. Local Grafana credentials default to `admin` / `admin`;
set `GRAFANA_ADMIN_USER` and `GRAFANA_ADMIN_PASSWORD` before starting it outside
an isolated developer machine.

## Configuration Ownership

Flink runtime settings are managed only in `infra/flink/conf/config.yaml`. The
source is mounted read-only and copied into each container's writable layer
before the official Flink entrypoint runs, preventing concurrent JobManager
rewrites of the host file. It contains ZooKeeper HA, checkpointing, RocksDB,
restart, memory, UID, S3, and Prometheus reporter settings. Restart the Flink
containers after changing it.

`infra/flink/Dockerfile` builds `flink-risk:2.2.1-java17` from the official
`apache/flink:2.2.1-scala_2.12-java17` image. It adds the exact
`flink-metrics-prometheus-2.2.1.jar` artifact from Maven Central and verifies a
pinned SHA-256 during the build. Run `make flink-image` after changing the
Dockerfile. `make local-up` also rebuilds it when required.

Job settings are managed in `infra/flink/risk-engine.properties`. The job reads
the file selected by `RISK_CONFIG_FILE`, or that repository path when launched
from the project root. A missing file, unknown key, or invalid value fails job
submission. Durations use ISO-8601 values such as `PT30S`. `${ENV_VAR}`
references are resolved at startup and fail fast when the environment variable
is missing. DLQ payloads are capped by
`dead-letter.max-raw-value-characters`; output records retain the original
length and truncation flag.

Use a deployment-unique `kafka.sink.transactional-id-prefix`. Its configured
transaction timeout must exceed the longest checkpoint plus expected restart
and outage duration, and Kafka broker `transaction.max.timeout.ms` must be at
least that value.

## Recovery Operations

Trigger a non-terminal savepoint:

```bash
JOB_ID=<job-id> make savepoint
```

Stop with source draining and a final savepoint:

```bash
JOB_ID=<job-id> make stop
```

Restore from a checkpoint or savepoint:

```bash
RESTORE_PATH=s3://flink-risk/savepoints/<savepoint> make submit
```

Print and persist the latest completed external checkpoint before maintenance:

```bash
JOB_ID=<job-id> make recovery-point
```

The recovery record defaults to
`tmp/flink-recovery/payment-risk-job.json` and includes the job ID, checkpoint
ID and external path. Override its location with `RECOVERY_POINT_FILE` when an
operator-managed path is preferred. This is a pointer to a rolling checkpoint,
not an independent backup; use `make savepoint` for a durable planned-operation
anchor.

If HA metadata no longer contains the JobGraph, resubmit statefully:

```bash
make recover
```

By default, recovery queries the last seven days of Prometheus history for the
latest completed checkpoint ID and constructs its path from
`execution.checkpointing.dir`. It requires that candidate's `_metadata` to
exist in MinIO before use, then validates and tries the local record as a
fallback. Configure `PROMETHEUS_URL`, `RECOVERY_LOOKBACK_SECONDS`, or
`RECOVERY_METRICS_CLUSTER_NAME` when needed. An explicit path takes precedence
over both automatic sources:

```bash
RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover
```

Recovery refuses to submit while a non-terminal job with the same name exists;
a host-level atomic lock also serializes local scripted submissions. Submission
rejects `FLINK_REST_URL` so the duplicate check and actual `flink run` cannot
target different clusters. Do not use `ALLOW_FRESH_START=true` as a recovery
shortcut: a checkpoint stores state, but cannot recreate a removed JobGraph
without submitting the job JAR.

Inspect HA members and the current leader:

```bash
make ha-status
```

Run a controlled leader failure and verify automatic job restoration:

```bash
CONFIRM_HA_DRILL=true JOB_ID=<job-id> make ha-drill
```

The drill refuses to stop a JobManager unless both JobManagers are running, the
job is `RUNNING`, and a completed checkpoint exists. Success requires the job
to return to `RUNNING`, report a restored checkpoint no older than the
pre-drill checkpoint, and complete a new checkpoint on the elected standby. It
starts the stopped JobManager again on both success and failure paths.

Run the controlled TaskManager process-exit drill separately:

```bash
CONFIRM_TM_DRILL=true JOB_ID=<job-id> make tm-drill
```

This drill requires a RUNNING job and a completed external checkpoint. It
terminates PID 1 inside the TaskManager container, checks that Docker's restart
policy brings the process back, verifies that the same job restores from a
checkpoint no older than the pre-drill checkpoint, and waits for a new
checkpoint. SIGTERM permits JVM shutdown hooks and is not equivalent to a real
OOM/exit-137; run that stronger test only in an isolated environment. The drill
also attempts to leave the TaskManager healthy on every exit path.

Without restored Flink state, the source starts from committed offsets and falls
back to earliest only when the consumer group has no committed offset. Changing
operator UIDs, state names, serializers, or `pipeline.max-parallelism` requires
an explicit state migration plan.

## Outputs

Consume committed decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --consumer-property isolation.level=read_committed \
  --from-beginning
```

Diagnostic topics are `payment-events-dlq`, `payment-events-late`, and
`payment-events-duplicate`. Flink metrics are exposed on host ports `19249`
(first JobManager), `19251` (second JobManager), and `19250` (TaskManager), and
are collected by Prometheus. Reporter settings remain in
`infra/flink/conf/config.yaml`; scrape and alert settings are in
`infra/prometheus/`.

## Production Boundary

Compose provides Flink process-level HA with two JobManagers, a three-member
ZooKeeper quorum, and durable MinIO HA metadata. It does not protect against
loss of the Docker host, the single Kafka broker, MinIO server, or TaskManager.
A production deployment must spread JobManagers and ZooKeeper members across
failure domains and provide multiple TaskManagers, replicated Kafka and object
storage, TLS/SASL, secrets outside configuration files, network policy,
backups, dashboards, and alerts.
The local Prometheus and Grafana containers are single instances intended to
validate configuration. Production must use persistent, backed-up monitoring
storage, authenticated access, an Alertmanager notification path, and redundant
monitoring outside the Flink failure domain.
