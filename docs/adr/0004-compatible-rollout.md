# ADR 0004 · Keep a compatible reader available for rollback

**Accepted for the local lab · 27 December 2026**

[Issue #5](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/issues/5) · [Trial design](../rollout/rfc.md) · [Measured results](../rollout/README.md)

## Context

A device can report a low network latency long after the measurement was taken. We need to keep the device's observation time for investigation. A broker timestamp, a database insertion time and a measured latency answer different questions.

The [previous parser](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/blob/84a377a8135ea6ec07c3b56ee39000baf279f660/src/main/java/dev/pedro/network/Reading.java) requires exactly three keys. Even a new *optional* key breaks that binary. Kafka may retain the new representation after the producer stops writing it. A replay, a lagging partition or an old restart image can therefore turn a rollback into a second incident.

## Decision

Keep `network.readings.v1` and the same partition key in this **closed group**. Expand storage first, then deploy readers that handle both shapes. Allow producers to emit the field only after the entire group and its replacement path are compatible. From the first extended write, **B is the oldest safe reader**. Keep that constraint for any replayable history, including restored backups and reprocessing tools.

| Reader | Original event | With `observedAt` | Eligible after the first extended write |
| --- | --- | --- | --- |
| A · frozen pre-change JAR | Accept | Reject | No |
| B · [first compatible release sources](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/727eee6a7a7250f60b2bef9ed9c6c1372042b8dc) | Accept | Accept | Yes |
| C · B plus a test-only delay | Accept | Accept | Remove on the latency signal |

The [two-JAR check](../../src/test/kotlin/dev/pedro/rollout/ContractProbe.kt) invokes the actual parsers in separate JVMs. C uses B's contract. The [test interceptor](../../src/test/kotlin/dev/pedro/rollout/CanaryWorker.kt) holds one record before parsing, so changing a validation rule cannot fix the injected fault.

## Contract and data integrity

Two different readings on `network.readings.v1` illustrate the boundary. The first has no device timestamp. The second has one, precise to the microsecond.

```json
{"eventId":"evt-07","deviceId":"ont-07","latencyMs":325}
```

```json
{"eventId":"evt-08","deviceId":"ont-07","latencyMs":105,"observedAt":"2026-12-20T14:00:00.000008Z"}
```

B's application sources, build file and container recipe match [`727eee6`](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/727eee6a7a7250f60b2bef9ed9c6c1372042b8dc). The exercise builds B from the checked-out project and compares it to the pinned A baseline. In a deployment, retain and test an immutable B image digest before enabling the new field.

- The [input parser](../../src/main/java/dev/pedro/network/Reading.java) allows only the original three fields and an optional `observedAt`. When present, use a real UTC date and time in `YYYY-MM-DDTHH:mm:ss[.ffffff]Z` form, years 0001–9999, with one to six fractional digits if present. Reject explicit null, offsets, extra precision, unknown keys, duplicate keys and trailing documents. Keep the 4 KiB input bound.
- The [migration](../../src/main/resources/db/migration/V2__reading_observed_at.sql) adds nullable `observed_at TIMESTAMPTZ` in a transaction with a two-second lock timeout. A legacy NULL means unknown. Inventing an observation time from database time would invalidate the measurement.
- The first successful insert for `eventId` wins, even if the directory lookup still needs retrying. [Replay validation](../../src/main/kotlin/dev/pedro/network/ReadingConsumer.kt) rejects a changed device or latency before the lookup. An omitted timestamp changes nothing. A different supplied timestamp, including one supplied for an old NULL, preserves the row and increments `lab_readings_observation_conflicts_total`. This unlabeled counter counts attempts and resets with the process. Use the original topic and restricted offsets for investigation.
- The six fields of `network.enriched.v1` stay unchanged. The observation time is internal metadata. Delivery remains at least once. A transactional receipt and counter update protect one downstream SQL effect for a given key. Irreversible external effects would need their own idempotency mechanism.

## Alternatives and consequences

| Alternative | Why we passed on it here |
| --- | --- |
| Ignore unknown fields globally | It would hide producer typos and would still leave A installed. |
| Update observation time on a replay | Delivery order would rewrite history, including unknown legacy values. If corrections become a requirement, model them as audited events. |
| Drop the column and redeploy A on failure | It destroys metadata while retained events can still fail A. |
| Versioned topic, replay and dual consumption | Useful for independently deployed consumers. This lab has one known group, so a second topic would add ordering and reconciliation work without exercising the specific boundary. |

A production release needs an inventory of independent consumers, deployment templates, scale-out paths, old images, replayers and retention policies. Unknown consumers or an unverified restart image block producer enablement. In that situation, use a separately versioned topic or agree on migration with each owner. This experiment checks processes and assignments in Docker. It cannot enforce an ECS deployment policy.

[Operator procedure](../operations.md#roll-back-a-reader-under-load) · [Local verification](../verification.md)
