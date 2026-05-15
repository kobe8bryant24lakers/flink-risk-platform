# Flink API Walkthrough

`PaymentRiskJob` introduces the core Flink APIs used in the first slice.

## Kafka Source

The job uses `KafkaSource<String>` to read normalized JSON payment events.

## Parsing

`JsonSerde.paymentEventFromJson` maps raw JSON into `PaymentEvent`.

## Event Time

`PaymentRiskPipeline.decisions` assigns timestamps from `PaymentEvent.eventTime` and uses bounded out-of-orderness watermarks.

## Keyed State

`AccountRiskProcessFunction` keys by `accountId` and stores:

- count of payments in the active window
- total amount in the active window
- active window end timestamp

## Timers

The process function registers an event-time timer at the end of each velocity window. When the timer fires, per-account window state is cleared.

## Operator UIDs

The first slice assigns stable UIDs to source, parse, watermark, process, serialize, and sink operators. Stable UIDs are required for reliable savepoint restore during future upgrade exercises.
