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

Consume risk decisions:

```bash
docker compose -f infra/docker-compose/compose.yaml exec kafka \
  /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic risk-decisions \
  --from-beginning
```
