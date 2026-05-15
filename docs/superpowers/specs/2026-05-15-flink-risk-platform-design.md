# Flink Risk Platform Design

Date: 2026-05-15

## Goal

Build a mature Java repository for studying and using Apache Flink end to end through one coherent production-style streaming application: a real-time payment risk and fraud detection platform.

The repository should teach Flink API usage, stateful stream processing, deployment, high availability, failure recovery, observability, and operational workflows through a single evolving system rather than disconnected examples.

## Current Technology Baseline

Use Java as the primary implementation language.

Use Apache Flink 2.2.x as the primary Flink line. As of 2026-05-15, the Apache Flink downloads page lists Apache Flink 2.2.0 as the latest stable release.

Use the Apache Flink Kubernetes Operator 1.14.x for Kubernetes deployment labs where operator-managed deployment is needed. As of 2026-05-15, the Apache Flink downloads page lists Flink Kubernetes Operator 1.14.0 as the latest stable operator release.

Relevant official references:

- https://flink.apache.org/downloads/
- https://nightlies.apache.org/flink/flink-docs-release-2.2/
- https://flink.apache.org/documentation/flink-kubernetes-operator-stable/

## Chosen Approach

Use a production-style risk platform rather than a collection of small examples.

The project will model a payment risk engine that consumes payment and account events, enriches them, evaluates rules, emits risk decisions and alerts, and can be deployed and operated locally and on Kubernetes.

Rejected alternatives:

- Algorithm-heavy fraud lab: useful for rule experimentation, but weaker for deployment, high availability, and Flink operations.
- Platform-only Flink operations repo: useful for infrastructure practice, but too thin as an application and less effective for learning stateful Flink APIs.

## Architecture

Core data flow:

```text
Kafka payment-events
  -> Flink PaymentRiskJob
      -> parse and validate
      -> assign event time and watermarks
      -> enrich with account and merchant reference data
      -> key by account_id, card_id, and merchant_id where appropriate
      -> evaluate velocity, geo/device, chargeback, merchant, and amount-pattern rules
      -> produce risk score and decision
  -> Kafka risk-decisions
  -> Kafka risk-alerts
  -> Postgres analytics tables
```

Supporting systems:

```text
Postgres: account, merchant, historical chargeback, and analytics tables
MinIO: S3-compatible checkpoint and savepoint storage
Prometheus: Flink and infrastructure metrics collection
Grafana: dashboards for runtime and business signals
Docker Compose: local development and end-to-end execution
Kind: local Kubernetes cluster
Flink Kubernetes Operator: operator-managed deployment and high availability labs
```

The first version should favor inspectable rules over machine learning. Rule behavior should be easy to test, explain, replay, and observe.

## Repository Structure

Use a multi-module Maven repository.

```text
flink-risk-platform/
  pom.xml
  README.md
  Makefile

  apps/
    risk-engine/
      src/main/java/.../PaymentRiskJob.java
      src/test/java/...

  libs/
    risk-domain/
      events, decisions, alerts, and reference models

    risk-rules/
      velocity, geo/device, chargeback, merchant, and amount-pattern rules

    risk-testkit/
      event fixtures, Kafka/Postgres helpers, and assertions

  infra/
    docker-compose/
      compose.yaml
      flink-conf.yaml
      prometheus.yml
      grafana/

    kubernetes/
      kind/
      operator/
      flinkdeployments/
      ha/
      savepoints/

  data/
    seed/
    sample-events/
    schemas/

  docs/
    00-architecture.md
    01-local-development.md
    02-flink-api-walkthrough.md
    03-state-checkpoints-savepoints.md
    04-kubernetes-deployment.md
    05-ha-failure-drills.md
    06-observability.md
    runbooks/

  scripts/
    build-image.sh
    start-local.sh
    submit-job.sh
    trigger-savepoint.sh
    run-failure-drill.sh
```

The first implementation should contain one deployable Flink application in `apps/risk-engine`. Shared domain, rule, and testing code should live in `libs/*` to keep the job focused and the rule logic independently testable.

## Event Model

The initial event set should include:

- `PaymentAuthorized`
- `PaymentCaptured`
- `ChargebackOpened`
- `AccountUpdated`

The initial outputs should include:

- `RiskDecision`
- `RiskAlert`
- invalid-event records for the dead-letter topic
- late-event records for late-data inspection

Events should include stable identifiers such as `event_id`, `payment_id`, `account_id`, `card_id`, `merchant_id`, and event-time timestamps. These fields are required for replay, deduplication, logs, metrics, tests, and debugging.

## Core Flink Job Behavior

The first deployable job should be `PaymentRiskJob`.

It should:

- consume normalized payment events from Kafka
- validate and parse events
- assign event time and watermarks
- enrich events with reference data from Postgres-backed account, merchant, and chargeback data
- evaluate stateful risk rules
- emit `RiskDecision` records to Kafka
- emit high-risk `RiskAlert` records to Kafka
- emit invalid records to a dead-letter Kafka topic
- emit late records to an inspection topic or side output
- write selected analytics results to Postgres

The job should use stable Flink operator UIDs from the start so savepoints and upgrades are teachable and reliable.

## Risk Rules

Initial rules:

- Velocity risk: too many payments or too much total amount within a time window.
- Geo/device risk: sudden country, region, device, or IP changes for the same account or card.
- Merchant/category risk: configurable thresholds for higher-risk merchant categories.
- Chargeback memory: accounts or cards with recent chargebacks receive higher baseline risk.
- Large amount risk: amount is compared against account or card history rather than only a global threshold.

Rules should produce explainable evidence, not only a numeric score. A `RiskDecision` should carry rule hits, score contribution, final score, and final decision.

## State And Time

The application should explicitly teach:

- event time
- watermarks
- keyed state
- timers
- window-like velocity logic
- late data handling
- checkpointing
- savepoints
- restore from savepoint
- operator UID stability

State should be partitioned by the key that matches the rule. For example, account velocity should be keyed by `account_id`, while merchant/category aggregation can use `merchant_id` or category keys.

## Error Handling

Failure paths must be explicit.

Invalid or unparseable records should go to a dead-letter Kafka topic with the original payload, parsing metadata, and failure reason.

Late events should be counted and optionally emitted for inspection. The job should document the allowed lateness policy for each relevant event stream.

Rule evaluation failures should be captured with rule name, event identifier, and reason. Non-corrupt business-rule failures should not crash the whole job. Failures that imply corrupted state, incompatible schema, or invalid deployment configuration should fail fast.

## Observability

The repo should include runtime and business observability.

Runtime observability:

- throughput
- input and output rates
- checkpoint duration and failures
- backpressure
- restart count
- Kafka lag
- TaskManager and JobManager health
- state size

Business observability:

- risk decision count
- alert volume
- rule hit counts
- score distribution
- invalid event count
- late event count

Logs should be structured and include useful identifiers such as `event_id`, `payment_id`, `account_id`, `merchant_id`, and rule names.

Grafana dashboards should be committed as versioned configuration, not manually configured state.

## Testing Strategy

Testing should be a first-class part of the learning path.

Layers:

- Unit tests for domain validation, rule logic, and score aggregation.
- Flink operator tests for keyed state, timers, watermarks, and late events.
- Integration tests with Kafka, Postgres, and the Flink job using Testcontainers.
- End-to-end Docker Compose tests that replay sample payments and assert expected outputs.
- Kubernetes drills that exercise deployment, failure, savepoint, restore, and upgrade behavior.

The test suite should make behavior reproducible. Sample events and expected outputs should be versioned under `data/`.

## Deployment Strategy

The project should support these deployment modes in order:

1. Local JVM execution for fast development.
2. Docker Compose with Kafka, Postgres, MinIO, Flink, Prometheus, and Grafana.
3. Standalone Flink cluster execution where useful for learning.
4. Kind Kubernetes cluster.
5. Flink Kubernetes Operator-managed application deployment.

Application Mode should be the preferred Kubernetes deployment style for the production-like path, because the job and cluster lifecycle are tied together and the application has stronger isolation.

## High Availability And Operational Drills

The repo should include scripted and documented drills:

- start the local stack
- submit the job
- replay sample payments
- inspect Flink UI
- trigger a checkpoint
- trigger a savepoint
- cancel and restore from savepoint
- kill a TaskManager and verify recovery
- kill the JobManager and verify high availability behavior
- deploy to Kind with the Flink Kubernetes Operator
- perform an upgrade using stable operator UIDs and savepoint restore
- inspect checkpoint, lag, and backpressure metrics during failure scenarios

Drills should include expected observations and commands, so the user can tell whether the system recovered correctly.

## Documentation Plan

The repo documentation should act as a curriculum:

- `00-architecture.md`: system overview and data flow
- `01-local-development.md`: local setup and common commands
- `02-flink-api-walkthrough.md`: API concepts shown through `PaymentRiskJob`
- `03-state-checkpoints-savepoints.md`: state, checkpoints, savepoints, and restore
- `04-kubernetes-deployment.md`: Kind and operator deployment
- `05-ha-failure-drills.md`: recovery and high availability exercises
- `06-observability.md`: metrics, logs, dashboards, and troubleshooting
- `docs/runbooks/`: operational recipes for common failures

## Initial Scope

The first implementation milestone should create a runnable but narrow vertical slice:

- Maven multi-module skeleton
- domain event models
- one Kafka source topic
- one `PaymentRiskJob`
- velocity and large-amount rules
- Kafka output for `RiskDecision`
- unit tests for rules
- basic Flink job test
- Docker Compose stack with Kafka and Flink
- initial README and local run instructions

Postgres enrichment, MinIO checkpoint storage, Grafana dashboards, Kubernetes deployment, and HA drills should follow after the first vertical slice is working.

## Success Criteria

The project is successful when a developer can:

- run the stack locally
- submit the Flink risk job
- replay sample payment events
- observe risk decisions and alerts
- understand the relevant Flink API concepts through the code
- run tests that cover domain logic and Flink behavior
- trigger and restore from savepoints
- deploy the same job to local Kubernetes
- kill Flink components and verify recovery
- inspect metrics and logs to explain runtime behavior

