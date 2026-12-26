# ADR 0001 · Observe worker loss between Kafka acknowledgment and outbox confirmation

**Status** · Implemented in [PR #2](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/pull/2) for [issue #1](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/issues/1)

**Date** · 2026-12-26

## Context

A reading can already be visible to consumers while its outbox row still looks pending. The [publisher](../../src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) first waits for Kafka acknowledgments, then writes publication timestamps in PostgreSQL. An abrupt process exit between those operations creates two independent recovery paths.

- Kafka must assign the lost input partitions to another member of the group.
- The [outbox store](../../src/main/kotlin/dev/pedro/network/OutboxStore.kt) must respect the existing 45-second lease before another claim can publish the reading again. The publisher runs on its own scheduler. Either worker can have claimed the reading, regardless of who consumed the input.

The [single-worker fixture](../recovery.md) already covers SQL rollback and offset replay. It advances one lease by hand, so it cannot tell us how long a surviving process waits or whether that process takes over the lost partitions.

## Decision

Run a matched control and crash in separate private Compose projects. Start two replicas of the same packaged Kotlin service with distinct Kafka client IDs, four input partitions, one output partition and one failure partition. Keep one broker, PostgreSQL and the synthetic HTTP directory. Use the existing production polling policy, group timeouts and lease duration.

1. Require two stable, nonempty partition assignments. Warm up the HTTP 503 and its successful retry. Record baseline offsets before sending any measured data.
2. Send one measured ID in isolation. The [test launcher](../../src/test/kotlin/dev/pedro/failover/FailoverWorker.kt) intercepts the first acknowledged attempt immediately before SQL confirmation. It records the owner durably without holding a connection or row lock while waiting. Control runs use the same launcher with the gate disabled.
3. The [observer](../../src/test/kotlin/dev/pedro/network/FailoverProbe.kt) checks the output bytes against the live, unconfirmed outbox row. Only then may the [host script](../../scripts/failover.ps1) send `SIGKILL` to the verified lab container. Reject a missed gate, expired lease, wrong owner, OOM exit or missing exit timestamp.
4. Measure stable ownership of all four partitions and the stored publication timestamp independently from the same Docker exit time. Never accelerate expiry. After a stable assignment, send one new reading on every partition and verify the commits and SQL rows before the remaining traffic.
5. Reconcile every output, committed inbox receipt and applied effect by ID. Require one additional byte-identical output for the interrupted ID and exactly one committed counter increment per ID. Fail on any missing or unexpected ID, quarantine pointer, outstanding publication or positive lag.

## Alternatives considered

| Alternative | Reason for the decision |
| --- | --- |
| Stop a random process during a burst | A run can pass without ever entering the gap between ACK and confirmation. |
| Advance the lease or roll back SQL | Useful for the existing fast regression. Both change the timing or failure mode under study. |
| Block inside a SQL trigger | The transaction could keep a lock while the observer waits. The test gate stops the publisher before it starts that transaction. |
| Enable a fault switch in the service | Production would carry a new failure path. Test classes load from a read-only mount, and a package check rejects them in the release JAR. |

## Consequences and limits

The additional test takes at least one natural recovery interval. CI checks a single pair and revalidates the [six archived observations](../failover/results.json). The local study uses three pairs. Timings describe observations on one Docker host, including polling and scheduling delays. They define no availability target.

The downstream guarantee covers the [inbox and counter](../../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) in the same PostgreSQL transaction for as long as receipts are retained. An external side effect needs its own deduplication mechanism. This experiment does not exercise broker loss, database failover, ECS replacement, AWS IAM or cross-region recovery.

## Follow-up

The first reading travels alone. This test deliberately waits for stable ownership before sending the rest of the workload. It establishes takeover and de-duplication. [ADR 0002](0002-continuous-traffic.md) covers the separate question of how long fresh readings wait when input continues throughout a crash.

## Reversal

Remove the failover CI steps, test launcher, probe, gate schema, scripts and evidence. Keep the [single-worker test](../../scripts/verify.ps1) and its package check. No service configuration, persistent database migration or cloud resource needs to be reverted.
