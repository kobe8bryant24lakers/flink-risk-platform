# OOM Capacity and Recovery Runbook

## Capacity Assumptions

This sizing uses an average input rate of 50 events/second, a four-times burst
target of 200 events/second, two parallel subtasks, and the configured 24-hour
deduplication TTL.

```text
dedup entries = 50 * 86,400 = 4,320,000
entries per subtask = 2,160,000
```

The exact RocksDB size depends on event ID and account ID lengths, serializers,
compaction, and tombstones. At a conservative 192-320 bytes per dedup entry,
live dedup state is approximately 0.83-1.38 GB in total, or 0.41-0.69 GB per
subtask. Active one-minute velocity windows are much smaller: at 50 QPS they
contain at most about 3,000 new events before out-of-orderness overhead.

Allow at least 10 GB of fast local temporary disk per TaskManager and 20 GB in
the checkpoint bucket. These are initial floors; production alerts must use the
observed RocksDB live-data and checkpoint sizes.

## Memory Envelope

One TaskManager runs two slots in a 4,096 MiB Flink process:

| Component | MiB | Purpose |
| --- | ---: | --- |
| Task heap | 1,152 | Kafka clients, JSON, operators, transient records |
| Managed memory | 1,536 | RocksDB block cache, indexes, and write buffers |
| Network | 256 | Streaming network buffers and checkpoint barriers |
| Task off-heap | 128 | Connector and native task allocations |
| Framework heap/off-heap | 256 | Flink runtime |
| JVM metaspace | 256 | Job and connector classes |
| JVM/native overhead | 512 | Thread stacks, GC, code cache, JNI headroom |
| Total | 4,096 | `taskmanager.memory.process.size` |

Docker allows 4,608 MiB for the TaskManager container, leaving 512 MiB outside
the Flink process envelope. Each of the two JobManagers uses a 2,048 MiB Flink
process in a 2,304 MiB container. Three ZooKeeper members use a 256 MiB Java
heap in 512 MiB containers. Do not lower container limits below these values.
Allocate at least 14 GB to the Docker runtime for the complete local HA stack.

## Preventive Alerts

Alert before an OOM using the Prometheus metrics exposed by the immutable
`flink-risk:2.2.1-java17` image. Base alert rules are stored in
`infra/prometheus/rules/flink-alerts.yml`; production alert routing must send
critical notifications through Alertmanager:

- Warning when JVM heap or direct-memory usage stays above 70% for 10 minutes.
- Critical when JVM heap or direct-memory usage stays above 85% for 5 minutes.
- Warning when RocksDB block cache, memtables, and table-reader memory approach
  85% of the 1,536 MiB managed-memory budget.
- Critical when RocksDB reports `is-write-stopped=1`, a pending memtable flush,
  or continuously growing pending-compaction bytes.
- Critical when no checkpoint completes for 90 seconds, checkpoint duration
  exceeds 60 seconds, or two consecutive checkpoints fail.
- Warning when checkpoint state exceeds 3 GB or MinIO capacity exceeds 70%.
- Critical on any TaskManager/JobManager restart or JVM OOM log signature.

Recalculate capacity when average traffic exceeds 100 QPS, the 24-hour TTL is
increased, checkpoint state exceeds 3 GB, or heap/managed memory exceeds 70%
during a 200 QPS soak test.

## Recovery Guarantees

RocksDB state is checkpointed incrementally every 30 seconds to
`s3://flink-risk/checkpoints`. Five completed checkpoints are retained. Kafka
source offsets and all four transactional sinks participate in the same
checkpoint, so replay after recovery does not expose duplicate committed
decisions to `read_committed` consumers. The local Kafka KRaft log is stored in
the `kafka-data` Docker volume so container recreation does not invalidate
checkpointed source offsets.

For a TaskManager OOM, `taskmanager.jvm-exit-on-oom` and
`-XX:+ExitOnOutOfMemoryError` terminate the process. Docker restarts it and the
running JobManager restores all keyed state, timers, dedup IDs, source offsets,
and pending sink transactions from the latest completed checkpoint.

The Compose stack runs two JobManagers with ZooKeeper leader election. An OOM
terminates the active process; the standby obtains leadership and recovers the
submitted JobGraph plus checkpoint pointer from `s3://flink-risk/ha`, then
restores keyed state and Kafka offsets from the latest completed checkpoint.
Docker restarts the failed JobManager, which rejoins as a standby. Manual job
resubmission is not part of the normal JobManager OOM path.

The deployed `config.yaml` contains the standalone HA contract:

```yaml
high-availability.type: ZOOKEEPER
high-availability.cluster-id: /flink-risk
high-availability.storageDir: s3://flink-risk/ha
high-availability.zookeeper.quorum: zookeeper-1:2181,zookeeper-2:2181,zookeeper-3:2181
```

Production must keep at least two JobManagers and place ZooKeeper members and
JobManagers in separate failure domains. The three local ZooKeeper containers
do not protect against Docker-host loss. Use a replicated object store; a
single local MinIO server is only a durable integration target. Kubernetes
deployments should use `KUBERNETES` HA instead of these ZooKeeper settings.

## Incident Procedure

1. Do not run `docker compose down -v`, delete the `flink-risk` bucket, change
   operator UIDs, or start the job without a restore path.
2. Check the Flink UI and logs to distinguish Java heap, direct/native, RocksDB,
   Metaspace, and container exit-code 137 failures.
3. For TaskManager OOM, wait for automatic restart and confirm that the job is
   RUNNING and reports a restored checkpoint before replaying traffic.
4. For JobManager OOM, run `make ha-status` and verify that the other
   JobManager became leader and the job returned to `RUNNING`. Do not submit a
   second copy of the job. Use manual recovery only if HA metadata itself is
   unavailable and the original cluster cannot recover:

   ```bash
   RESTORE_PATH=s3://flink-risk/checkpoints/<job-id>/chk-<n> make recover
   ```

5. If the process repeatedly OOMs, stop input or reduce source rate. When the
   job is still responsive, create a drained savepoint with `JOB_ID=<id> make
   stop`, increase memory or parallelism, then restore from that savepoint.
6. Verify a new checkpoint completes, Kafka consumers use `read_committed`, and
   duplicate/late/DLQ rates return to baseline before closing the incident.

Heap dumps and fatal JVM logs persist in the `flink-taskmanager-logs`,
`flink-jobmanager-logs`, and `flink-jobmanager-standby-logs` Docker volumes.
Copy them for analysis and remove old heap dumps after the incident so
diagnostic storage cannot fill the host.

Run the controlled recovery test after deployment and after every Flink or
state-schema upgrade:

```bash
CONFIRM_HA_DRILL=true JOB_ID=<job-id> make ha-drill
```
