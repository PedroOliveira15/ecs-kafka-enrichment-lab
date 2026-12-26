# ADR 0003 · Detect stalled input partitions independently of the worker

**Accepted for the local exercise** · 26 December 2026 · [Experiment](../partitions/README.md) · [Previous measurement decision](0002-continuous-traffic.md)

## Why

In the previous continuous study the median p95 of first effects on transferred partitions reached 45.062 s. Every run finished with zero lag. An operator looking only at the final count or at the outbox would miss a user-visible delay. We need to notice missing input progress even if a JVM disappears.

## Decision

Run a read-only [Kafka Admin observer](../../src/test/kotlin/dev/pedro/network/PartitionObserver.kt) in its own container. It neither subscribes nor commits. Read the four committed positions first, then the four log ends. The two reads are not atomic. A concurrent commit can transiently inflate lag. Keep a Boolean assignment gauge when broker state permits it. Membership can outlive the process until a session expires.

Use a 5 s scrape and a 1 s rule evaluation. Given three consecutive healthy observations from the same group, check each input partition independently.

1. Reject missing offsets, invalid ages, regressions, inconsistent positions or intervals outside 4–6 s. A missing value is unknown. The completeness gate covers all four partitions.
2. Require the end offset to grow in both intervals while the committed position remains unchanged across all three observations. Require a final lag of at least ten records.
3. Expose the affected partition numbers as a Prometheus warning. Use the observation-health alert for unavailable data. The warning means that recorded commits stopped under load. It cannot identify the cause.
4. Pass one fresh three-scrape window to an optional Java process. The independent v2 policy recomputes eligibility before asking a local engine about a fixed symptom. Only a supported `QUEUE_BACKLOG` can reach a human as a specific recommendation. The decision never changes Kafka, SQL, scaling or timeouts.

Keep the existing one-worker v1 export and the two-worker v2 input separate. Pending outbox rows say nothing about progress through input. The observer and both fault fixtures are outside the production JAR.

## Alternatives

| Option | Consequence |
| --- | --- |
| Sum lag over the group | Loses the distinction between retained and transferred partitions. |
| Use membership alone | A dead process can be listed as owner. During reassignment, ownership may be unavailable. |
| Alert on a single large sample | Batches and concurrent reads can briefly inflate lag. |
| Route every scrape to a model | Inference can be slower than the sample's useful lifetime. It adds no evidence about ownership. |
| Shorten the session immediately | Trades faster detection for unnecessary rebalances during pauses. Keep the existing settings until a separate fixed-cohort comparison measures that cost. |

## Acceptance and limits

Before the fresh trials, the ten sampling phases of each of four archived crashes identified the affected pair in 9.171–14.085 s. Four archived healthy runs stayed quiet. Phases from one run are correlated. The [regression test](../../scripts/test_partitions.py) rechecks those calibration traces separately.

For new trials, both affected partitions must be firing within 20 s of the verified Docker exit, before the probe observes stable ownership. No stall warning may appear for retained partitions, a healthy paired control or a separate three-second processing pause. The run must end with no lag, no stranded output and one committed effect for each of 721 measured IDs. The 20 s budget is a falsifiable local target. It does not include notification transport, an operator or inference.

A legitimate long batch can still trigger this rule. A slow consumer that keeps committing can escape it. An idle partition provides no evidence of a stall. Missing data suppresses a specific recommendation even when another lane looks bad. Adjust this policy using real commit cadence and application objectives before considering any deployment.

## Reversal

Run `scripts/continuous.ps1` without the partition overlay to keep the original experiment. Omit `-TriageJar` to keep metrics and alerts without inference. A newly observed false warning, an unhandled stale window or a measurable change in worker throughput warrants investigation before using the rule elsewhere.
