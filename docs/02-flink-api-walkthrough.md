# Flink API Walkthrough

`PaymentRiskJob` uses Flink's DataStream APIs for an event-time payment risk
pipeline.

## Kafka Source and Validation

`KafkaSource<PaymentKafkaRecord>` retains topic, partition, offset, timestamp,
key, and value metadata. `PaymentKafkaRecordDeserializationSchema` catches JSON
and contract failures instead of failing the job. `PaymentRecordRouter` sends
those records to a dead-letter side output. Oversized raw values are truncated
to a configured bound so a poison record cannot grow beyond the DLQ topic's
message limit merely because it is wrapped in metadata.

The source uses committed group offsets, disables Kafka auto-commit, commits on
successful checkpoints, and reads only committed upstream transactions.

## Event Time

Watermarks are assigned directly at the Kafka source so each partition tracks
progress independently. Bounded out-of-orderness and idle-partition detection
come from `risk-engine.properties`. Events at or behind the current watermark
are routed to a late-event side output.

## Keyed State and Timers

`AccountRiskProcessFunction` keys by `accountId` and stores one accumulator per
event-time velocity window. A timer removes the exact window at its end, so
out-of-order records cannot overwrite another active window.

A TTL-backed map suppresses repeated `eventId` values and emits duplicates to a
separate topic. The dedup retention must cover the velocity window plus allowed
out-of-orderness.

## Exactly-Once Sinks

Decisions, dead letters, late events, and duplicates each use a distinct Kafka
transactional ID prefix and `DeliveryGuarantee.EXACTLY_ONCE`. Transactions are
committed when Flink completes a checkpoint. Downstream consumers must use
`isolation.level=read_committed`.

## Operator UIDs and Configuration

Every stateful or externally connected transformation has a stable UID, and
`pipeline.auto-generate-uids` is disabled. Flink runtime settings live in
`infra/flink/conf/config.yaml`; the Java job does not override checkpointing,
state backend, restart, or memory settings.
