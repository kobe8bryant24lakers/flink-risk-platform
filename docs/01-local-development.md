# Local Development

Run all tests:

```bash
make test
```

Build the deployable JAR:

```bash
make package
```

Start Kafka and Flink:

```bash
make local-up
```

Create Kafka topics:

```bash
make topics
```

Submit the Flink job:

```bash
make submit
```

Replay sample events:

```bash
make replay
```

Inspect the Flink UI:

```text
http://localhost:18081
```

Inspect MinIO:

```text
http://localhost:19001
```

Use `minioadmin` / `minioadmin` for the local console. The Docker Compose
stack creates the `flink-risk` bucket automatically. Flink stores checkpoints
under `s3://flink-risk/checkpoints` and uses `s3://flink-risk/savepoints` as
the default savepoint location.

Consume risk decisions:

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
