# Two Kafka offsets, one counted reading

**English** · [Português (Brasil)](recovery.pt-BR.md) · [Recorded trace](recovery.tsv) · [Run the lab](../README.md#2-run-the-worker-locally)

Kafka accepted a synthetic network reading at offset **35**. The database rolled back the update that would have marked the outbox row as published. On retry, Kafka accepted the same key and bytes at offset **36**. The downstream PostgreSQL counter advanced **once**.

The outbox can publish again after a failed confirmation. A downstream consumer can also restart before committing its offset. The first case produces a new offset. The second can replay an old one. Both carry the same business key, so the [consumer](../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) uses `eventId` to identify a reading.

## What happened

The [probe](../src/test/kotlin/dev/pedro/network/RecoveryProbe.kt) starts after the [backlog check](verification.md). At that point, partition 0 of `network.enriched.v1` holds 35 records. A new group starts at 35 and the probe adds one reading, `evt-recovery`, at input offset 3. All the numbers below come from the [captured TSV](recovery.tsv).

| Checkpoint | Record | Log end | Group | Attempts | Pending | Receipts | Counter |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Confirmation rolled back | 35 | 36 | 35 | 1 | 1 | 0 | 0 |
| Published again | 36 | 37 | 35 | 2 | 0 | 0 | 0 |
| Counter rolled back | 35 | 37 | 35 | 2 | 0 | 0 | 0 |
| Counter committed | 35 | 37 | 35 | 2 | 0 | 1 | 1 |
| Same offset replayed | 35 | 37 | 36 | 2 | 0 | 1 | 1 |
| Second publication read | 36 | 37 | 37 | 2 | 0 | 1 | 1 |

The record column identifies the output offset being observed or processed. The group column is the **next** offset stored in Kafka. Before the consumer applies anything, a separate reader observes the output without advancing the group. The log end advances from 35 to 37. Reopening the consumer adds no records to Kafka.

## How to read the evidence

1. **Publication rollback.** The [publisher](../src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) requests a marker only after an acknowledgment. A test-only [PostgreSQL trigger](../src/test/resources/recovery.sql) rejects the first marker for this ID. A sequence records that the trigger ran even though the transaction rolled back. The probe also reads the first record from Kafka and checks the marker is absent.
2. **Second publication.** The [fixture](../src/test/kotlin/dev/pedro/network/RecoveryFixture.kt) removes the trigger and makes just this lease due. The regular worker claims the row again and confirms attempt two. The probe compares both keys and payload bytes, then checks that no outbox rows are pending. The worker's normal lease remains 45 seconds.
3. **Consumer rollback.** A second trigger rejects the counter update after the write. The test checks the expected SQL state, zero receipts and zero increments. Kafka still stores 35 for the group. The next transaction can safely accept the reading.
4. **Restart after commit.** The consumer commits the receipt and increment in one transaction, then closes before committing the Kafka offset. A new consumer resumes at 35 without seeking. It recognizes that receipt, commits 36, recognizes the second publication, then commits 37. Auto-commit is disabled.

A separate control calls the same consumer directly with two distinct IDs on a second device. Its counter reaches two. Reusing one ID with a changed latency raises a conflict, and replaying the original still has no effect. These controls add no Kafka offsets.

## Reproduce locally

Follow the [download and prerequisites](../README.md#1-download-the-project). From the project root run the same integration mode as CI.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check
```

Expect `PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending`. The script saves `target/recovery.tsv` and checks each row in order against [the recorded result](recovery.tsv). The standard command without monitoring runs the same fault injections. Interactive `Explore` skips them. Only the disposable test process mounts the compiled test classes. No AWS credentials are needed.

**Scope.** The worker publishes at least once. The single-effect guarantee here covers the receipt and counter in one PostgreSQL transaction while the [receipt](../src/test/resources/inbox.sql) is retained. A separate HTTP call would need its own idempotency contract. The test uses one broker, one partition and one worker, injects SQL failures and closes a consumer at a specific boundary. A [separate experiment](failover/README.md) covers an abrupt process exit and consumer group rebalancing across four input partitions. Broker failover remains outside both tests.
