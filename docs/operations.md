# Operating the outbox publisher

[English guide](../README.md) · [Guia em português](../README.pt-BR.md) · [Experiment](benchmark.md) · [Verification](verification.md)

## Decision

One scheduled call used to lease one row and wait 500 ms **after** the call completed. A burst therefore queued behind the timer even when Kafka and the directory were healthy. Shortening the timer to 50 ms improves that burst at the price of more empty database calls. The chosen design changes both the amount of work per claim and the time until the next poll.

1. The consumer still acknowledges individual input records. It performs the HTTP lookup outside a database transaction. The enrichment update and the outbox insert commit together.
2. One atomic [PostgreSQL statement](../src/main/kotlin/dev/pedro/network/OutboxStore.kt) leases up to 16 due rows. `FOR UPDATE SKIP LOCKED` lets another publisher bypass locked candidates. The transaction ends before the first Kafka send.
3. [BatchSender](../src/main/kotlin/dev/pedro/network/BatchSender.kt) submits sends without waiting for each previous future. It checks a 15 s shared budget between submissions and before waiting for replies. A single submission may still block for `max.block.ms` (5 s). A pause can outlast the 45 s lease.
4. A second statement marks only confirmed rows whose attempt number still matches an unexpired lease. All marked rows share the same transaction timestamp. A failed, missing or unsubmitted send remains eligible for retry after lease expiry. On a confirmation transaction failure even acknowledged sends can be replayed.
5. After a successful nonempty poll, wait 5 ms. Empty polls wait 25, 50, 100, 200, 400, 800 and then 1,000 ms. A failure uses the ceiling. The next successful batch resets the delay. A record arriving just after an idle poll can wait nearly a second before its first claim.

**Delivery contract.** Publication is at least once. The attempt check prevents a stale database update. It cannot retract an event accepted by Kafka. A downstream consumer must apply the effect and persist its `eventId` atomically. The key is the event ID. There is no ordering guarantee across readings from the same device. A permanently rejected record needs investigation and can continue retrying in this lab.

The [recovery experiment](recovery.md) shows how to distinguish a second publication at a new Kafka offset from reprocessing the same offset after a consumer restart. In both cases the downstream transaction protects the counter. The [six checkpoints](recovery.tsv) include the next offset stored by Kafka and the receipt count stored by PostgreSQL.

## Observe a run

Run `pwsh -NoProfile -File ./scripts/verify.ps1 -Monitoring Explore` from the project root. Use the printed loopback URL and temporary local credentials. Type `b` in the terminal to generate another burst. Press Enter to finish. The check mode in CI uses the internal network only.

[Prometheus](../monitoring/prometheus.yml) scrapes `GET /metrics` every 5 seconds. The [Grafana dashboard](../monitoring/outbox.json) is provisioned with the data source. The local server caches its read-only backlog sample for five seconds. The query examines at most 10,001 rows, including leased records. Treat 10,001 as a lower bound. A scrape can miss a short-lived backlog. Counters restart with the worker.

| Signal | What it means | First check |
| --- | --- | --- |
| `up` or `lab_outbox_snapshot_up` is zero | Worker unreachable or backlog sample stale | Check container health, the database connection pool and schema. Disregard stale gauges. |
| `lab_outbox_oldest_seconds` rises with `lab_outbox_pending` | Accepted work is waiting to publish | Compare successful polls to failed polls. Check broker availability and the outbox index. |
| `lab_outbox_unconfirmed_total` rises | Some leased rows lack a definite reply | Check Kafka acknowledgment times and producer errors. Wait for lease expiry before intervening. |
| `lab_outbox_stale_total` rises | Acknowledged rows no longer held by this attempt | Check long pauses and database stalls. Inspect downstream deduplication before any replay. |
| `lab_outbox_confirmation_failures_total` rises | At least one send was acknowledged and its SQL confirmation call threw | Check the marker, attempt and downstream receipt before considering a replay. The transaction outcome can be unknown. |
| `lab_directory_timeouts_total` rises | The HTTP client reached a connect or request deadline | Compare the change with the change in all directory failures. HTTP status errors alone do not increment this counter. |
| `lab_directory_failures_total` grows with few pending rows | Enrichment may be failing before the outbox insert | Check the HTTP dependency and the failure topic. The dashboard alone cannot establish input consumer lag. |
| `lab_readings_observation_conflicts_total` rises | A replay supplied a timestamp that differs from the original value, including a stored NULL | Check producer clocks and replay logic. Preserve the original row. Compare rates with replay attempts. A restart resets this counter. |
| `lab_readings_quarantined_total` rises | The error handler published a replay pointer | Examine the original record in a controlled environment. Avoid copying payloads into incident reports. |

The histogram measures time from insertion to the SQL marker. The dashboard estimates its p95 since startup. The [benchmark](benchmark.md) uses producer timestamps and exact ranks, so its numbers cover more of the path. A poll failure can also mean a database exception, in which case the worker cannot classify every individual delivery.

The [v1 integration](telemetry.md) exports worker counters. A pending outbox or an isolated 503 cannot justify a specific Kafka lag or directory timeout recommendation. The [v2 exercise](partitions/README.md) reads the independent group positions on the input topic.

## Act on a partition warning

1. Open the [partition dashboard](../monitoring/partitions/dashboard.json). First check `lab_kafka:window_ready`. A value of zero means that the detector lacks a complete window. Check the observer and the latest successful commits before interpreting missing series. `KafkaPartitionObservationUnavailable` can fire while a fresh group is starting.
2. For `KafkaInputPartitionStalled`, compare the end and committed positions per partition. Check unaffected partitions too. Compare the normal batch interval and rebalance history. Even a dead process may still appear assigned.
3. Consult the most recent independent downstream effects. Use `QUEUE_BACKLOG` only as a human checklist for an active stall. Recheck current evidence when a recommendation expires. Never reset offsets or scale automatically based on this rule.
4. Separate the end of a stall from complete recovery. Commits can resume with backlog. Independently confirm zero final lag, no pending rows and one business effect per ID.

## A reading is late during worker recovery

Start with the [continuous experiment](continuous/README.md) and its [measurement decision](adr/0002-continuous-traffic.md). The independent observer runs only in this lab.

1. Check the latest complete samples and their age. Missing or stale offsets leave lag unknown. Check the group membership history before interpreting an aggregate.
2. Compare the partitions previously owned by each worker. If only the reassigned partitions are behind, inspect the timeline from process loss through stable ownership. Increasing the publisher batch size cannot process input a consumer has not yet read.
3. If input offsets advance while effects are late, check enrichment failures, the age of pending outbox rows, the interrupted lease and the downstream receipt. Compare a fixed set of IDs while new records continue to arrive. A retry of an already visible output is a separate event from the first effect of a new reading.
4. Verify that commits reach the fixed input positions, every expected ID has one effect and new traffic continues. Confirm that quarantined and pending counts return to their expected values. Preserve the receipts. Record unresolved gaps before changing a timeout.

## Roll back a reader under load

1. **Before B starts**, verify the pre-change schema and apply the [additive migration](../src/main/resources/db/migration/V2__reading_observed_at.sql) separately to a populated database. A lock timeout aborts expansion. Investigate blockers, retry only when safe and verify the nullable `TIMESTAMPTZ` column without a default. The fresh-install schema alone cannot upgrade an existing table.
2. **Before the first extended write**, keep producers on the old shape. Inventory all readers and restart images. Verify the two formats against B, check stable partition ownership and retain a known-good B image. The [first compatible source revision](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/727eee6a7a7250f60b2bef9ed9c6c1372042b8dc) identifies B for this lab. A live release needs its own verified image digest. If any reader or its replacement can still be A, leave the flag off.
3. **On a breach**, stop new timestamp emission, mark the current input positions and oldest outstanding ACK, and replace the unhealthy candidate with B. Keep the compatible reader available through retention and any later replay or restore. Leave the column, group offsets, outbox markers and receipts intact. The [lab trigger](rollout/rfc.md) uses a five-second threshold and a test-only producer. Choose a service-specific rule before any live release.
4. **Confirm recovery** using the cutoff cohort, receipts and business counter. Check the retained extended ID, original-shape traffic after cutoff, zero lag on each partition and no valid events in quarantine. Verify that a completed replay adds no effect. A restored worker count alone cannot prove recovery. Investigate unresolved gaps before resuming extended writes.

## Change and rollback

`OUTBOX_BATCH_SIZE` accepts 1–64 (default 16). `OUTBOX_IDLE_LIMIT_MS` accepts 100–5,000 (default 1,000). Start with one publisher. Observe pending age, delivery errors and idle polls alongside the consumer's effects. Inspect an independent Kafka group lag measurement when diagnosing input delay.

For an existing database, review the additive columns and index in [schema.sql](../src/main/resources/schema.sql) before deploying the worker. The lab initializes a fresh schema automatically in the local profile only. Existing rows get migration time as a lower bound for their age. Test DDL locking and plan any index rollout separately. The old `ready_messages` index on an existing installation is not rebuilt by `IF NOT EXISTS`.

Only in an isolated **legacy-only** database and topic with no extended records or replays, stop the new publishers and verify outstanding leases before starting the [original worker](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/59f1c307c2336e0268ed1063558d984514ac8dc8). Retain the additive columns and allow 45 s for old leases to expire. Avoid mixing versions because the original publisher does not check attempt numbers. Never clear publication markers to speed up recovery. Verify downstream effects by business key.

The Compose exercises use synthetic data, a single broker and disposable storage. No AWS services, production credentials or public metrics endpoints are required.
