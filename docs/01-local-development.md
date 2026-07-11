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
make submit
make replay
```

Run `make ha-status` to print the elected JobManager and active Flink UI URL.
The candidates are `http://localhost:18081` and `http://localhost:18082`.
The MinIO console is at `http://localhost:19001`; local credentials default to
`minioadmin` / `minioadmin`. Override them with `MINIO_ROOT_USER` and
`MINIO_ROOT_PASSWORD`.

## Configuration Ownership

Flink runtime settings are managed only in `infra/flink/conf/config.yaml`. The
source is mounted read-only and copied into each container's writable layer
before the official Flink entrypoint runs, preventing concurrent JobManager
rewrites of the host file. It contains ZooKeeper HA, checkpointing, RocksDB,
restart, memory, UID, S3, and Prometheus reporter settings. Restart the Flink
containers after changing it.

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

Print the latest completed external checkpoint before maintenance:

```bash
JOB_ID=<job-id> make recovery-point
```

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
to return to `RUNNING` and complete a new checkpoint on the elected standby. It
starts the stopped JobManager again on both success and failure paths.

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
`payment-events-duplicate`. Prometheus metrics are exposed on ports `19249`
(primary JobManager), `19251` (standby JobManager), and `19250` (TaskManager).

## Production Boundary

Compose provides Flink process-level HA with two JobManagers, a three-member
ZooKeeper quorum, and durable MinIO HA metadata. It does not protect against
loss of the Docker host, the single Kafka broker, MinIO server, or TaskManager.
A production deployment must spread JobManagers and ZooKeeper members across
failure domains and provide multiple TaskManagers, replicated Kafka and object
storage, TLS/SASL, secrets outside configuration files, network policy,
backups, dashboards, and alerts.
