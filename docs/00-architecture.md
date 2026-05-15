# Architecture

The first slice contains one Flink application: `PaymentRiskJob`.

```text
payment-events Kafka topic
  -> PaymentRiskJob
      -> parse JSON into PaymentEvent
      -> assign event time and watermarks
      -> key by accountId
      -> maintain per-account velocity state
      -> evaluate large-amount and velocity rules
      -> serialize RiskDecision
  -> risk-decisions Kafka topic
```

The code is split so business rules can be tested without Flink:

- `risk-domain` owns stable event and decision contracts.
- `risk-rules` owns deterministic scoring logic.
- `risk-engine` owns Flink sources, sinks, watermarks, keyed state, and operator UIDs.
