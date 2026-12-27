# Reversing a Kafka upgrade with old and new events in flight

**English** · [Português (Brasil)](README.pt-BR.md) · [Project](../../README.md) · [Design and release rule](rfc.md) · [ADR 0004](../adr/0004-compatible-rollout.md)

**Keep the compatible reader.** A device can report a low latency even when the measurement is old. Adding `observedAt` preserves when the device measured it. The frozen Java reader rejects the fourth key. Turning the field off stops new writes, but a partition can still hold the extended format. Restoring the oldest JAR would put delayed records at risk.

## What happened under load

We sent the same 480 scheduled IDs over four partitions for 60 seconds in each arm. The unchanged group and two planned restarts stayed within the five-second budget. With the second reader deliberately stalled, **37 readings exceeded five seconds**. All were on its partitions. Replacing that candidate with a compatible worker restored two active readers. Every ID had one downstream effect.

![Two controls stay below 1.5 seconds. In the canary trial, P2 and P3 queue work while P0 and P1 progress. The backlog clears before the second compatible reader is ready.](rollback.svg)

| First local series · p95 to first effect | P0 | P1 | P2 | P3 | Over 5 s | Effects |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Healthy | 0.399 s | 0.401 s | 0.399 s | 0.402 s | 0 | 480/480 |
| Two planned restarts | 0.406 s | 0.408 s | 0.418 s | 0.419 s | 0 | 480/480 |
| Delayed candidate, then reversal | 0.402 s | 0.403 s | 10.944 s | 11.019 s | 37 | 480/480 |

[First series](results.json) · [Summary](summary.json) · [Fresh repeat](repeat.json) · [Repeat summary](repeat-summary.json) · [Plot source](../../scripts/plot_rollout.py)

**Repeatability.** A second series rebuilt the original JAR, tested both parsers directly and repeated all three arms on fresh stacks. It recorded 38 over-budget readings in the canary and zero in the two controls. The trigger fired 5.021 s into the watch. The queued work cleared 9.390 s after the trigger. Both readers owned work again after 14.614 s. Across the two series, all **2,880 scheduled deliveries** committed once in their own databases. Each arm reused the same 480 business IDs. Twelve preliminary readings and the replay and invalid-input checks per arm are excluded.

<details>
<summary>One additional attempt missed the restoration deadline</summary>

Between these two series the test rejected a canary run at the [60 s restoration check](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/blob/caae01a488539468f6762c387b0477473c69b476/src/test/kotlin/dev/pedro/rollout/RolloutProbe.kt#L126-L129). The two workers did receive assignments, but too late. The run ended before final reconciliation. We excluded the **entire attempt**, including its two passing controls. Neither the number of effects nor the precise cause of that canary delay is known.

The restart control in that attempt took 22.159 s from single ownership to two-reader assignment, up from 7.878 s in the first series. The 180 readings sent over those 22.159 s each reached the inbox in under 0.901 s. That interval includes starting the JVM and group reassignment. It does not measure downtime.

For the repeat, we added numeric timing markers for rejected runs and packaged the probe classes into a read-only test JAR to reduce file lookups on a Windows bind mount. The first series loaded the test classes from a read-only directory. The repeat also checks both parsers directly. We kept the workload, production reader, group settings, five-second trigger and 60 s deadline fixed. The repeat cannot isolate the effect of packaging.

</details>

### Follow one retained reading

In the first canary trial, `roll-0163` blocked partition 2. Behind it, **`roll-0171` at offset 45** already had a Kafka acknowledgment and an observation time. At the checkpoint, the group's next position was still 43. Neither ID had a reading row or an inbox receipt. After the reversal, `roll-0171` committed **12.910 s after its ACK** with the original timestamp preserved.

| Time from the first send | Observation |
| ---: | --- |
| 1.871 s | Both active readers are B. The test producer begins including timestamps on alternate ticks. |
| 6.000 s | Replace the second B with C. Both own partitions by 15.406 s. |
| 20.007 s | Begin the watch. C stalls before parsing. |
| 21.008 s | The producer receives the ACK for `roll-0171`. |
| 25.046 s | The oldest pending ACK is 5.038 s old. The release rule triggers. |
| 25.052 s | Disable new timestamps and freeze the cohort of 204 acknowledged IDs. |
| 25.076 s | C exits, 29.8 ms after the trigger. |
| 33.918 s | The first durable effect for `roll-0171` is confirmed. |
| 34.032 s | Every ID in the cohort has its effect, 8.986 s after the trigger. |
| 41.529 s | Both B readers own work again, 16.483 s after the trigger. Traffic continues. |

**Why three clocks matter.** The release rule observes outstanding work from Kafka ACK to first confirmed SQL effect. The table of p95 values starts at the producer's first send and includes all 120 scheduled IDs per partition, even outside the watch. Recovery of queued work and restoration of two readers are separate events. The JSON's `drainUs` starts at flag cutoff, about 5 ms after the trigger in this run. The chart starts its intervals at the trigger.

## How we ruled out a pre-existing delay

In [the first CI run after merge](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/runs/52177619653/job/161347318151), a five-second breach appeared **5.111 ms** into the watch. The candidate had not yet recorded a blocked key. The harness rejected the attempt. An earlier ACK was already waiting, and that trace could not identify why. An interrupted publication was one possible explanation.

We changed the test in three ways. The outgoing B now stops taking new leases and waits for full SQL confirmation of its own active publications before a planned exit. The test rejects an existing breach before it arms C, then starts the fault only on a fresh tick. It still watches every outstanding acknowledgment. The trigger must be attributable to an ACK observed after the watch began on a partition owned by C. The abrupt exit, workload and deadlines remain unchanged. See [the revised protocol](rfc.md#additional-checks-after-the-first-ci-run-on-main) and [concurrent handoff tests](../../src/test/kotlin/dev/pedro/rollout/PublicationDrainTest.kt).

**Separate handoff rehearsal.** The control and planned restarts recorded 0 and 0 readings over five seconds. The delayed candidate recorded 43. The trigger fired 5.524 s into the watch. All 208 acknowledged IDs in the cutoff cohort had their first effect 10.395 s after the trigger. Full B/B ownership returned after 15.697 s. All three arms had 480 effects each. This rehearsal is separate from the original two series and their chart. [Handoff data](handoff.json) · [Verified summary](handoff-summary.json)

## What the harness verifies

1. [A real schema change](../../src/test/kotlin/dev/pedro/rollout/RolloutMigration.kt) first times out under lock contention. Retry after release and a second application leave four legacy rows with no invented observation time.
2. A/A, A/B and B/B each process one original message per partition. These 12 warm-ups stay outside the timed stream. The producer flag is guarded by reader version and actual assignments.
3. [The observer](../../src/test/kotlin/dev/pedro/network/RolloutStore.kt) checks the stored timestamps against the generated inputs, the six-field enriched payload, publication markers, inbox receipts and business counter. Each arm finishes with zero missing IDs, zero valid inputs in quarantine, zero pending publications and zero input lag.
4. Three post-window replays produce no extra effects. Repeating a timestamp, changing it and supplying one for a legacy NULL preserve the first stored value. The last two increment an unlabeled conflict counter. Three separately invalid inputs produce exactly three offset-only pointers.
5. [The verifier](../../scripts/check_rollout.py) checks every row in `traffic.rows`. Each row contains `[idNumber, partition, offset, sendUs, ackUs, effectUs, extended]`. Times share the observer's monotonic clock in microseconds. The ordered digit strings hold counts or presence flags by ID. A missing effect fails the run before p95 can be reported.

## Reproduce the study

**1. Download.** The [ZIP](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/archive/refs/heads/main.zip) is enough for offline inspection. Extract it and open the folder containing `pom.xml`. For the live trial, use a full clone so Git can rebuild the original JAR.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
```

**2. Verify the two original series and the handoff rehearsal.** Install Python 3.10 or later. No additional Python packages are needed. On Windows use `python` in place of `python3` if needed.

```sh
python3 -B scripts/check_rollout.py docs/rollout/results.json
python3 -B scripts/check_rollout.py docs/rollout/repeat.json
python3 -B scripts/check_rollout.py docs/rollout/handoff.json
python3 -B scripts/plot_rollout.py docs/rollout/results.json --check docs/rollout/rollback.svg
```

Expect three `PASS` lines per series and a chart match. The verifier reconstructs the decision and checks the recorded observations. It cannot independently query a database after removal.

**3. Run the experiment.** Use JDK 21, Maven 3.9+, Git, PowerShell 7.4+ and a local Docker engine with Linux containers and Compose v2+. The first build needs network access for public dependencies and images. Check that Maven runs on Java 21. Allow several minutes.

```sh
java -version
mvn -version
docker compose version
pwsh -NoProfile -NonInteractive -File ./scripts/rollout.ps1
```

Use `-Python /path/to/python` to specify a different interpreter. The [script](../../scripts/rollout.ps1) runs the unit tests, builds the original and compatible JARs, probes both contracts and starts a disposable stack for each arm. Expected markers include

```text
A | original accepted | extended rejected
B | original accepted | extended accepted
PASS | control | 480 effects | ...
PASS | restart | 480 effects | ...
PASS | canary | 480 effects | ...
Verified the release and compatible rollback in target/rollout.json
```

Inspect `target/rollout.json` and `target/rollout-summary.json`. Treat `.candidate.json` as unverified and `.previous.json` as an earlier run. Rebuild a graph for your own series with `python3 -B scripts/plot_rollout.py target/rollout.json --output target/rollback.svg`. Timing and ownership can vary. The script removes the containers and volumes it creates. Save any results you want to keep before the next clean build.

## Limits

These local trials use synthetic traffic, a single broker, an HTTP fixture and two worker JVMs in one isolated container. The assigned partitions and the clocks are observed. The delay is deliberately inserted in test code. The planned restart exits gracefully and the stalled candidate is forcibly removed, so the observed difference also includes group recovery. The experiment demonstrates one **transactional SQL effect** per ID. It makes no guarantee about arbitrary external calls. No AWS resources or ECS deployment were used. Review [the rollback procedure](../operations.md#roll-back-a-reader-under-load) before applying these ideas to another system.
