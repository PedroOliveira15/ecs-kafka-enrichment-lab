# One worker stops after Kafka acknowledges a reading

**Two replicas · four input partitions · one local broker · three matched pairs**

The surviving worker took over all four input partitions and confirmed the interrupted publication in each crash run. Kafka recorded the interrupted reading **twice**. The PostgreSQL counter advanced **once for that ID**. Every other measured ID also produced exactly one increment.

[Decision record](../adr/0001-worker-failover.md) · [Six observations](results.json) · [Offline checker](../../scripts/check_failover.py) · [Instruções em português](../../README.pt-BR.md#teste-a-queda-de-uma-réplica)

## Results per run

| Scenario | Measured inputs | Output records | Distinct IDs | Receipts | Counter increments | Final lag by partition | Pending / quarantined |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Control, each of 3 | 1,100 | 1,000 | 1,000 | 1,000 | 1,000 | 0, 0, 0, 0 | 0 / 0 |
| Crash, each of 3 | 1,100 | 1,001 | 1,000 | 1,000 | 1,000 | 0, 0, 0, 0 | 0 / 0 |

**One example.** In pair 1, `worker-b` owned input partitions 2 and 3. The host stopped it after an acknowledgment for `fail-0001` at output offset 1. The surviving `worker-a` took all four partitions and processed `fail-0003` at input partition 2, offset 0. The first reading reappeared at output offset 2. The inbox applied its effect once.

## Two independent recovery times

Both intervals start at the Docker process exit timestamp. The surviving publisher can reclaim a lease while Kafka is still assigning input partitions. Adding the two intervals would overstate the observed delay.

| Pair | Stopped worker | Lease remaining at exit | All 4 partitions assigned | SQL publication marker | Output offsets for `fail-0001` |
| --- | --- | ---: | ---: | ---: | --- |
| 1 | `worker-b` | 43,879 | 45,061 | 44,826 | 1, 2 |
| 2 | `worker-b` | 43,936 | 44,972 | 44,583 | 1, 2 |
| 3 | `worker-b` | 44,249 | 42,379 | 44,258 | 1, 203 |
| **Median** | | **43,936** | **44,972** | **44,583** | |
| **Maximum** | | **44,249** | **45,061** | **44,826** | |

All intervals are in milliseconds. The assignment time includes polling and scheduling delay. The SQL time uses the surviving worker's stored `published_at`, which PostgreSQL sets with `now()` in the confirmation statement. This measures the transaction timestamp. Disk flush latency is outside this measurement. The outbox lease lasts 45 seconds from the original claim. It is already running when Docker stops the worker.

The SQL marker appeared 9–947 ms after the first lease expired. In two of three runs, the marker preceded the first observation of stable ownership. In pair 3, the survivor had already taken over the input partitions when the lease expired. Another 201 records appeared between the two copies of `fail-0001`. This is why comparing adjacent Kafka records alone would miss a replay.

## How the test rules out false positives

```mermaid
sequenceDiagram
    participant P as Publishing worker
    participant K as Kafka
    participant D as PostgreSQL
    participant H as Test harness
    participant S as Surviving worker
    P->>D: Claim fail-0001 for 45 seconds
    P->>K: Publish fail-0001
    K-->>P: ACK
    P->>D: Record test gate before confirmation
    H->>K: Read the acknowledged bytes and offset
    H->>D: Check bytes, first lease and missing marker
    H--xP: SIGKILL only the gated container
    par Input ownership
        K-->>S: Assign all four partitions
        H->>K: Send one new ID on each partition
        S->>D: Persist new readings
    and Outbox recovery
        S->>D: Claim again after natural expiry
        S->>K: Republish the same bytes
        K-->>S: ACK
        S->>D: Confirm the second attempt
    end
    H->>K: Read every measured output
    H->>D: Apply transactional inbox and verify each ID
```

1. **Start clean.** Each round creates private Kafka, PostgreSQL and HTTP containers with no published ports. Two [test launchers](../../src/test/kotlin/dev/pedro/failover/FailoverWorker.kt) run the packaged application in the same input group. A [separate observer](../../src/test/kotlin/dev/pedro/network/FailoverKafka.kt) reads the output by manual assignment. It never joins that group. Both workers must own partitions before traffic starts.
2. **Match the input.** An initial HTTP 503 and successful retry consume one warm-up ID. The measured [workload](../../src/test/kotlin/dev/pedro/network/FailoverWorkload.kt) uses seed `4217`, 1,000 unique IDs and 100 exact replays, 25 per input partition. Each key is its event ID. The observer records a SHA-256 digest over partition, key and payload in acknowledged send order. The offline checker rebuilds the expected input independently. The final input positions are `[276,275,275,275]`, including the warm-up at partition 0, offset 0. Subtract the initial `[1,0,0,0]` to get 275 measured deliveries per partition.
3. **Pin the failure boundary.** The first measured ID travels alone. Only the worker that received the acknowledgment for attempt one can write the gate. The observer compares bytes, lease and unpublished SQL state before arming it. The [host script](../../scripts/failover.ps1) matches the worker to its project, service, name and full container ID. It requires exit 137 with no OOM kill. The gate stays off in controls. No fixture updates an outbox lease in this test.
4. **Prove takeover with fresh traffic.** After stable reassignment, send four new IDs, one per input partition. Check committed offsets and enriched rows before sending the remaining 995 IDs and 100 replays. Each crash trace retains a witness from a partition formerly assigned to the stopped member. The original publisher may differ from the worker that consumed the input.
5. **Reconcile by ID.** The [probe](../../src/test/kotlin/dev/pedro/network/FailoverProbe.kt) drains the measured output and checks every key, payload and offset. It records a new effect only after the [transactional inbox](../../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) returns success. The strings `output`, `receipts` and `effects` contain one digit per ID from `fail-0001` through `fail-1000`. Only the first digit in `output` can be 2, exclusively in a crash. The checks reject a missing ID paired with an extra effect even if the total remains 1,000.

## Reproduce

Use the branch containing this report. The [setup guide](../../README.md#1-download-the-project) covers Git, JDK 21, Maven 3.9+, PowerShell 7.4+ and local Docker Compose with Linux containers. Add Python 3.10+ for evidence checks. Use `python` on Windows if needed. From the repository root, run the first two commands offline with Python alone.

```sh
python3 -B scripts/check_failover.py docs/failover/results.json
python3 -B -m unittest discover -s scripts -p 'test_check_failover.py' -v
pwsh -NoProfile -NonInteractive -File ./scripts/failover.ps1 -Pairs 3
python3 -B scripts/check_failover.py target/failover.json
```

[CI](../../.github/workflows/verify.yml) runs one fresh pair and verifies the archived three pairs separately. For a shorter local check use `-Pairs 1` and pass `--pairs 1` to the last command. A successful run prints `PASS | Failover`. A failed run prints the stage or exit state and available counts. Rebuild without `-SkipBuild` after changing the test classes. Keep only complete, verified pairs. Never publish Docker logs or local secrets.

## Scope

Captured on 2026-12-26 UTC using the [test implementation](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/commit/57553f7eb1ec1ddeb9b744da380a11a09eb258ab) and the repository's [pinned images](../../compose.yaml). The preliminary pilot is excluded. The publisher at the gate happened to be `worker-b` in all three recorded runs. The harness selects the actual owner on every run. This small local sample cannot establish an AWS recovery objective. There was no ECS deployment, broker failure, external model call or payment operation. The single effect holds for the receipt and counter in one PostgreSQL transaction while the receipt is retained.
