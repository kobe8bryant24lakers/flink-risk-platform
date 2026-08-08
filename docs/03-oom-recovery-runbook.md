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
`flink-risk:2.2.1-java17` image. Checked-in rules in
`infra/prometheus/rules/flink-alerts.yml` cover:

- JVM heap above 70% for 10 minutes (warning) or 85% for 5 minutes (critical).
- RocksDB write-stop or pending-flush signals.
- No completed checkpoint for 90 seconds, duration above 60 seconds, at least
  two checkpoint failures in five minutes, or checkpoint state above 3 GiB.
- Missing/down scrape targets, unexpected JM/TM target counts, no registered
  TaskManager, no RUNNING job, job restarts, and JVM CPU-time resets that reveal
  a fast TaskManager/JobManager process restart.

Flink's reporter does not expose a reliable direct-memory maximum, Docker
restart/OOM reason, MinIO capacity, or JVM log signatures. Production must add
cgroup/container and object-store metrics plus log-based OOM alerts, route
critical notifications through Alertmanager, and keep monitoring outside the
Flink failure domain. Pending-compaction growth should also be trended in the
production metrics backend; the local rules cover immediate RocksDB stalls.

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

Task failures use exponential-delay restart instead of a short fixed retry
window. The delay starts at 5 seconds, doubles up to 2 minutes, and applies 0.1
jitter to avoid synchronized restart storms. A job that remains stable for 10
minutes resets the backoff. Restart attempts use Flink's unlimited default, so
a transient worker or dependency outage cannot exhaust a finite retry budget
and move the job to global `FAILED`; the 2-minute ceiling still bounds retry
frequency. An unrecoverable failure will therefore keep retrying and must be
detected by restart/checkpoint alerts, investigated, and intentionally canceled
or restored by an operator.

The Compose stack runs two JobManagers with ZooKeeper leader election. An OOM
terminates the active process; the standby obtains leadership and recovers the
submitted JobGraph plus checkpoint pointer from `s3://flink-risk/ha`, then
restores keyed state and Kafka offsets from the latest completed checkpoint.
Docker restarts the failed JobManager, which rejoins as a standby. Manual job
resubmission is not part of the normal JobManager OOM path.

There is an important terminal-state boundary: once a job reaches a global
terminal state such as `FAILED`, `FINISHED`, or `CANCELED`, Flink can remove its
JobGraph/execution plan from HA storage. A retained checkpoint contains operator
state and source offsets, not the executable JobGraph, so it cannot by itself
make the session cluster recreate the job after that removal. Logs containing
`Removed job graph` or `Removed execution plan` are therefore a signal to use
an explicit stateful resubmission, not to wait indefinitely for HA failover.

Before maintenance and while the job is available, persist the latest completed
external checkpoint:

```bash
JOB_ID=<job-id> make recovery-point
```

The command prints the checkpoint path and atomically records the job ID,
checkpoint ID, and external path in
`tmp/flink-recovery/payment-risk-job.json`. `RECOVERY_POINT_FILE` may point to a
separately backed-up operator location. This file is only a pointer to one of
the five rolling checkpoints; use a savepoint when a long-lived planned
recovery anchor is required. If HA later loses the JobGraph, `make recover`
first finds the latest completed checkpoint observed during the last seven days
of Prometheus history, constructs its path from `execution.checkpointing.dir`,
and verifies that checkpoint's `_metadata` in MinIO before use. An unavailable
candidate falls back to the validated local record. Use an explicit
`RESTORE_PATH=... make recover` only when intentionally overriding both sources.
Submission paths block a duplicate non-terminal `payment-risk-job`, serialize
local submissions with an atomic host lock, and reject an external
`FLINK_REST_URL` that could make the check and submission target different
clusters. A submission with no state requires the explicit
`ALLOW_FRESH_START=true` acknowledgement.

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
The recovery script's automatic `_metadata` check intentionally targets this
Compose MinIO service; a production object store needs an equivalent authenticated
HEAD/stat check, or operators must supply an independently verified explicit
`RESTORE_PATH`.

## Incident Procedure

1. Do not run `docker compose down -v`, delete the `flink-risk` bucket, change
   operator UIDs, or start the job without a restore path. If the job is still
   reachable, run `JOB_ID=<job-id> make recovery-point` before disruptive
   maintenance.
2. Check the Flink UI and logs to distinguish Java heap, direct/native, RocksDB,
   Metaspace, and container exit-code 137 failures.
3. For TaskManager OOM, wait for automatic restart and confirm that the job is
   RUNNING and reports a restored checkpoint before replaying traffic.
4. For JobManager OOM, run `make ha-status` and verify that the other
   JobManager became leader and the job returned to `RUNNING`. Do not submit a
   second copy of the job. Use manual recovery only if HA metadata itself is
   unavailable, the job reached a global terminal state, or logs show its
   JobGraph/execution plan was removed. First let the recovery command discover
   the latest checkpoint from Prometheus history or its fallback record:

   ```bash
   make recover
   ```

   Override automatic discovery only when the intended checkpoint/savepoint has
   been independently verified:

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

Also exercise TaskManager process restart and state restoration without
injecting a real OOM:

```bash
CONFIRM_TM_DRILL=true JOB_ID=<job-id> make tm-drill
```

The TaskManager drill is destructive to the local worker process. It requires
explicit confirmation, a RUNNING job, a registered TaskManager, and a completed
external checkpoint; success requires the same job to restore and then complete
a new checkpoint. The drill sends SIGTERM from inside the container, so JVM
shutdown hooks may run; it validates restart/recovery wiring but does not replace
an isolated OOM/exit-137 chaos test.
