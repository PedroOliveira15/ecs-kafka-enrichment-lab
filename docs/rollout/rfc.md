# RFC · Can we reverse a Kafka reader upgrade under load?

[Issue and acceptance criteria](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/issues/5) · [ADR 0004](../adr/0004-compatible-rollout.md) · [Results and reproduction](README.md)

## Hypothesis

With all readers compatible before the first extended write, the producer can stop emitting `observedAt` and a healthy reader can finish the retained work after a slow candidate is removed. An unchanged control and planned restarts should stay within the watch budget. A deliberately stalled candidate should cross it and force a reversal. Reject the candidate even if every reading eventually arrives.

## Fixed workload

One local broker, four input partitions, one output partition, one failure partition, two Spring Boot worker JVMs, a synthetic HTTP directory, PostgreSQL and a separate inbox observer. Use the classic consumer group protocol, an 8 s session timeout and a 2 s heartbeat. The probe controls only the child JVMs it starts. Repeat the entire sequence on a clean stack for each arm.

1. **Establish the old system.** Build A from `84a377a8135ea6ec07c3b56ee39000baf279f660`. Initialize its original schema. Write one original event per partition to A/A. Check four receipts and no failures.
2. **Exercise the migration.** Hold an incompatible lock in a separate transaction. Require SQLSTATE `55P03` and an unchanged schema. Release the blocker, retry, apply again and check the column type, nullability, lack of a default and four unchanged NULLs. A real operator would stop the release to investigate the blocker before retrying.
3. **Roll the readers.** Replace one A with B, then the other. At each stage require four more original receipts, stable assignments and zero pending work. The twelve warm-up IDs stay outside timed results.
4. **Drive the test.** For 60 s schedule one record per partition every 500 ms. IDs `roll-0001` through `roll-0480`, device, partition and latency follow [the same plan](../../src/test/kotlin/dev/pedro/network/RolloutPlan.kt) in every arm. Sends do not wait for effects. Fail on drift over two seconds. Check both B processes and complete ownership before enabling the producer flag at or after 1.75 s. Only even ticks while enabled include a synthetic UTC time. Each partition must receive both formats and more traffic after the cutoff.
5. **Compare the same slot.** At 6 s leave B/B unchanged, replace the second B with a fresh B, or replace it with C. Verify the survivor takes all partitions before reusing the slot and require both workers to own work by 35 s. Wait until at least 20 s and one second after the group is ready. Arm the delay only on C. The second planned restart follows the watch window, just as replacing C follows the trigger. A graceful B exit and a forced C exit have different rebalance costs. The comparison includes both the injected delay and the different exit path.

## Release rule

[Earlier continuous controls](../continuous/README.md) put a typical healthy partition p95 around 0.4 s. The [issue](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/issues/5) fixes **five seconds** as a deliberately generous local intervention budget. It is an experiment parameter. A customer-facing objective would require an agreed service budget and more load data.

During a six-second watch, [sample](../../src/test/kotlin/dev/pedro/rollout/RolloutGate.kt) approximately every 100 ms. Find the **oldest producer ACK still waiting for a committed inbox effect**. A sample at or above five seconds ends the watch immediately. A sample more than one second late invalidates the run. Arm names and eventual percentiles do not enter the decision. The controls must finish the watch without a trigger. The canary must trigger. The harness ends the flag window in all arms for comparison.

At cutoff, freeze the cohort of IDs already acknowledged. Before stopping C, prove that the blocked ID and a **different extended ID** behind it are absent from both SQL tables, that the input offset has not advanced past the block and that the broker already has the later record. Stop C, verify the survivor owns all partitions, add B and require the B/B assignment before the minute ends. Keep the expanded column and all offsets. Measure the final effect of the cutoff cohort independently of restoration. A surviving reader may clear the queue first.

## Additional checks after the first CI run on main

The [rejected run](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/runs/52177619653/job/161347318151) crossed a five-second threshold just 5.111 ms into the canary watch. The original test failed safely at the blocked-record check. The earlier cause could not be identified from that log. The following refinements apply to the [handoff rehearsal](handoff.json) and all new live trials. Both original archives remain unchanged.

1. On each planned B exit, close publication admission **on that worker only**. A [test-only decorator](../../src/test/kotlin/dev/pedro/rollout/PublicationDrain.kt) includes a claim already in SQL before the result is known. Wait up to six seconds for all of its admitted batches to receive full confirmations. An ambiguous result, a missing attempt or a timeout invalidates the handoff. The wait starts inside the measured replacement time. Only after a private confirmation may the parent send SIGTERM. The other worker and the feed continue. C is still killed without a drain.
2. Check the oldest outstanding acknowledgment before arming. Reject a prior breach and emit bounded age, pending and leased counts. Keep **all** ACKs in the watch. A previously acknowledged message that crosses the budget during the watch still stops the release and invalidates the fault attribution.
3. Mark the watch first. Only the next complete scheduled tick or a later one can block C. At the first breach require the oldest outstanding ACK to be on a partition owned by C and acknowledged after the watch began. The blocked key's ACK must also be fresh. A sibling partition can have an earlier ACK than the intercepted record. The offline verifier checks whether the measured age can be explained by such an ACK given the sampling interval. We did not change the workload, five-second budget, six-second window or the 35 s and 60 s deadlines.

These controls isolate a local experiment. The deployed application would require its own shutdown protocol, readiness checks and instrumentation. No production deployment is implied.

## Acceptance checks

- Reconcile all 480 first effects per arm. Require one receipt and one counter increment per ID, correct stored observation times, unchanged six-field output, all committed input positions at 123, zero final lag, no pending outbox rows and no valid events in quarantine. A duplicate publication is counted and must not create another effect.
- Report per-partition nearest-rank p95 and count sends taking more than five seconds to reach their first effect. Never exclude missing effects to improve percentiles. The 60 s send-to-effect measure and the six-second ACK watch use different start points and windows.
- Replay one completed extended ID with identical and changed metadata, then supply metadata for a legacy NULL. Expect two conflict observations, unchanged stored values and no extra outputs.
- Send explicit null, an unknown key and a conflicting latency separately. Require exactly three failure pointers at partition 0 offsets 126–128, unchanged receipts and a final group position of 129 on that partition.
- Recompute the decision and reconcile the published rows [offline](../../scripts/check_rollout.py). Reject any incomplete series. Repeat in CI with newly built JARs. Preserve the difference between evidence recorded locally and independent checks in CI.

## Questions for deployment review

1. Which consumer manifests, scheduled replayers and scale-out images prove that a strict reader cannot rejoin?
2. Who owns corrections when a producer reuses an ID with a different observation time?
3. What latency budget and rollback window would protect actual users at peak traffic?
