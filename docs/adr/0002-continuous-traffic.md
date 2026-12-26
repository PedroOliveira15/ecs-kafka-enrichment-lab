# ADR 0002 · Measure fresh readings while Kafka reassigns partitions

**Status** · Implemented for [issue #3](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/issues/3)

**Date** · 2026-12-26

## Context

[ADR 0001](0001-worker-failover.md) isolates an acknowledged output, stops its publisher and checks every ID after recovery. The input group catches up in every recorded run. A customer looking at a stale telemetry reading has a different question. How long did that reading take to reach the downstream counter while a worker was missing?

The lease on the interrupted outbox row and the Kafka group assignment can recover in either order. The original output is already visible when the publisher dies. Using its retry time as a proxy for a new reading would conflate two paths.

## Decision

Keep the original experiment. Add a separate [local harness](../../scripts/continuous.ps1) around the same packaged worker, two replicas, four input partitions and one broker. Use one private Compose project per run. Compare a healthy control and a crash with the same ordered inputs, warmed connections and unchanged worker settings.

1. **Verify the fault.** Warm every partition and confirm a committed position. Isolate a single sentinel. Match the acknowledged output to its unconfirmed first lease. Only the disposable publisher at that gate may be killed. The worker that published it can differ from the worker that processed its input.
2. **Schedule independently.** For 90 seconds, submit one new reading to each partition every 500 ms. Every tenth tick also repeats the first four readings of that ten-tick block. Keep sending while the host stops the publisher and the group recovers. Check actual send and acknowledgment times against the plan. A blocked producer would hide delay by sending fewer readings when the system is slow.
3. **Measure the effect.** A live test consumer reads the output without joining the input group. Use one monotonic clock in the probe JVM from the first send of each fresh ID through the first successful return of [the inbox transaction](../../src/test/kotlin/dev/pedro/network/ReadingInbox.kt). A replay cannot reset this clock. Keep the sentinel and warm-ups out of the 720 fresh latencies.
4. **Compare the same IDs.** Observe process exit and the first stable assignment of all four partitions to the survivor. Require new traffic on every partition inside that interval. Split readings by the partition owner immediately before the crash. Compare each cohort against the same IDs in its control. Keep individual pairs visible.
5. **Observe the backlog independently.** Sample the input group's committed positions and log ends per partition. Missing values stay unknown. At takeover, freeze the high-water mark of inputs acknowledged by then. Report when the group reaches that position and when all corresponding IDs first have a committed downstream effect. New traffic continues during this check.

## Alternatives

| Option | Reason for declining |
| --- | --- |
| Change the earlier failover sequence in place | Losing its quiet interval would change what the archived runs prove. |
| Infer input lag from outbox depth | A reading waiting on an unassigned partition has no outbox row yet. |
| Pause sends until each effect returns | The producer would reduce the offered rate precisely when capacity is impaired. |
| Subtract timestamps from Docker, PostgreSQL and the producer | Clock skew and transaction start times would enter the latency calculation. Host and SQL times are reserved for validating the fault and lease. |
| Lower timeouts first | A shorter lease can increase duplicate publication. Group settings change sensitivity to transient pauses. Measure the affected stage before tuning either. |

## Consequences and limits

The [offline verifier](../../scripts/check_continuous.py) checks offered load, coverage and individual effects. The two offset reads are observations at slightly different instants. Peaks are sampled and the first stable assignment includes polling delay. The exit observation follows Docker's exit, so the comparison window is conservative. Time to a commit return includes the test consumer and its database round trip. User interface latency, broker loss, cloud failover and production availability objectives are outside this test.

The receipt and counter share one transaction. A unique effect depends on retaining the receipt. External side effects require their own idempotency policy. No production configuration, cloud credentials, model calls or public endpoints are needed.

## What the evidence changed

Across [the three recorded pairs](../continuous/README.md), the median p95 for matched IDs on reassigned partitions rose from 0.413 s in the controls to 45.062 s during the crashes. The retained partitions stayed at 0.411 s during the crashes. In each run the original output had already reached the downstream inbox before the incident. Waiting for the sentinel to be published again would measure a different problem.

In a [separate run from a clean clone](../continuous/README.md#what-if-the-other-worker-stops), the other worker stopped. The high-latency group moved from P0 and P1 to P2 and P3 with the change in ownership. This second direction is a cross-check. It is excluded from the three-pair medians.

Check input ownership and committed positions first when only the reassigned partitions are delayed. The median additional wait for downstream effects at the frozen cutoff was 1.625 s after observed takeover. Keep the current timeouts and lease until a separate experiment can compare faster detection with false evictions and replay risk. The [operator guide](../operations.md#a-reading-is-late-during-worker-recovery) explains which evidence to collect.

## Reversal

Remove the continuous scenario, its evidence and the corresponding CI steps. Keep the original test, its shared helpers and the release JAR check. No deployed service, persistent schema or account changes need to be reversed.
