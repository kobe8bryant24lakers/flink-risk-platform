# Architecture

The first slice contains one Flink application: `PaymentRiskJob`.

```text
payment-events Kafka topic
  -> KafkaSource with committed-offset restore and per-partition watermarks
      -> invalid JSON / invalid contract -> payment-events-dlq
      -> valid PaymentEvent
          -> key by accountId
          -> deduplicate by eventId
              -> duplicate -> payment-events-duplicate
          -> reject events behind the watermark
              -> late -> payment-events-late
          -> maintain event-time velocity windows
          -> evaluate large-amount and velocity rules
          -> risk-decisions
```

All four Kafka sinks use checkpoint-coordinated transactions. Consumers that
require end-to-end exactly-once visibility must set `isolation.level` to
`read_committed`.

The code is split so business rules can be tested without Flink:

- `risk-domain` owns stable event, rejection, dead-letter, and decision contracts.
- `risk-rules` owns deterministic scoring logic.
- `risk-engine` owns Kafka integration, validation, watermarks, keyed state, metrics, and stable operator UIDs.
- `infra/flink/conf/config.yaml` owns Flink runtime reliability settings.
- `infra/flink/risk-engine.properties` owns job, topic, and rule settings.

The Docker Compose deployment runs two equivalent JobManagers. A three-member
ZooKeeper ensemble elects one leader, while JobGraph and recovery metadata are
stored under `s3://flink-risk/ha`. Both JobManagers use the same configuration
and memory envelope, so the standby can take over without a capacity change.
All Flink processes run the project-owned `flink-risk:2.2.1-java17` image,
which extends the official Flink image with the matching Prometheus reporter.

```text
                    +-> JobManager leader -------+
ZooKeeper quorum ---|                              |-> TaskManager
                    +-> JobManager standby ------+
                              |
                              +-> MinIO HA metadata/checkpoints
```

Prometheus scrapes both JobManager candidates and every TaskManager directly.
Grafana is an optional Compose profile with a provisioned Prometheus data source
and Flink dashboard. Neither monitoring component participates in the Flink HA
control path.

This validates process-level HA but remains an integration topology because all
containers share one Docker host, Kafka has one broker, MinIO has one server,
and there is one TaskManager. Production must place ZooKeeper and JobManagers in
separate failure domains and use multiple TaskManagers, replicated Kafka/object
storage, TLS/SASL, secret management, and external monitoring/alerting.
