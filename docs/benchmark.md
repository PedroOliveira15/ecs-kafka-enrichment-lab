# Measuring Kafka outbox delivery under bursts and at idle

**24 December 2026 UTC · Local engineering experiment**

[Original worker](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/59f1c307c2336e0268ed1063558d984514ac8dc8) · [Measured change](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/commit/f8a342b251edf412508777fce33c90ab7343dd75) · [Reproduction script](../scripts/benchmark.ps1) · [Operating guide](operations.md)

The original publisher could finish a healthy HTTP lookup quickly and still leave a network reading waiting in PostgreSQL for nearly half a minute. [Spring fixed delay](https://docs.spring.io/spring-framework/reference/integration/scheduling.html) starts after each invocation completes. Publishing one record per call with a 500 ms delay puts the timer directly in the drain path.

The new publisher confirmed up to 16 rows together and reduced the median burst p95 from **28.941 s to 0.884 s** (−96.9%). Empty claims fell from **120 to 60** over a minute. Changing only the original timer to 50 ms improved burst latency but caused 1,177 idle calls. The adaptive worker met both local goals, with p95 below five seconds in all three bursts and no increase in idle claims.

![The adaptive worker had the lowest burst p95 and the fewest idle claim attempts across the three configurations.](benchmarks/comparison.svg)

## Results and evidence

Every line below represents three warm bursts. Each burst sent 60 distinct events followed by six identical replays. In each configuration, the 198 timed input records yielded 180 distinct enriched outputs, one per ID. The failure topic stayed empty.

| Configuration | Burst p95, milliseconds | Median p95 | Empty claims | Evidence |
| --- | ---: | ---: | ---: | --- |
| One row, fixed 500 ms | 28,941 / 28,991 / 28,763 | 28,941 ms | 120 in 60.002 s | [Events](benchmarks/Original/events.csv) · [Bursts](benchmarks/Original/summary.csv) · [Idle](benchmarks/Original/idle.csv) |
| One row, fixed 50 ms | 3,448 / 3,395 / 3,357 | 3,395 ms | 1,177 in 60.001 s | [Events](benchmarks/Fixed50/events.csv) · [Bursts](benchmarks/Fixed50/summary.csv) · [Idle](benchmarks/Fixed50/idle.csv) |
| Up to 16 rows, adaptive | 513 / 884 / 1,065 | 884 ms | 60 in 60.002 s | [Events](benchmarks/Adaptive/events.csv) · [Bursts](benchmarks/Adaptive/summary.csv) · [Idle](benchmarks/Adaptive/idle.csv) |

**Why the third burst took longer.** The first adaptive markers appeared 467, 841 and 1,022 ms after the corresponding inputs. The intervals from first to last marker were only 47, 44 and 45 ms. This is consistent with waiting for the next poll after a quiet period. Within each burst there were four groups of 16, 16, 16 and 12 rows. For sparse traffic with a strict freshness requirement, tune the 1 s ceiling or consider a wake-up signal and keep a polling fallback.

**Limits.** Three bursts on one host in a fixed order give a local comparison. The adaptive change includes batching, timing, fencing and instrumentation. This test does not isolate the contribution of each change. It does not estimate sustained throughput, consumer completion time, cloud costs, high availability or behavior after a crash between Kafka acknowledgment and SQL commit. Consumers still need idempotency.

## What was counted

- **Initial conditions.** One fresh Compose project per configuration, a single Kafka broker, one partition per topic, PostgreSQL, one worker and a synthetic HTTP directory. One warm-up event exercised the HTTP 503 → 200 recovery. The measured bursts then used the healthy fixture and a single device. First input times spanned 11–18 ms within a burst. A new producer submitted each burst after the previous one drained.
- **Latency.** For each unique ID, subtract the first input [Kafka `CreateTime`](https://kafka.apache.org/44/configuration/topic-configs/) from the PostgreSQL `published_at` marker, in milliseconds. PostgreSQL [`now()`](https://www.postgresql.org/docs/17/functions-datetime.html) is the transaction start time for the update after the broker acknowledgment. This includes producer queuing, consumption, lookup, outbox waiting and the broker round trip. SQL commit and downstream consumption occur later. The synthetic device latency of 325 ms is a payload field.
- **Statistics.** Nearest-rank p50 and p95 are the 30th and 57th sorted measurements per burst. The headline takes the middle of the three p95s. The summary field `last_marker_ms` spans earliest input to last marker. `observed_rate_per_s` uses 59 inter-record gaps divided by the first-to-last marker span. Rows confirmed together share a timestamp, so that short interval can give a high ratio. It excludes initial waiting and must not be used as a capacity estimate.
- **Idle activity.** After the checks drained the queue, two [`pg_stat_statements`](https://www.postgresql.org/docs/17/pgstatstatements.html) snapshots around `pg_sleep(60)` counted executions of the reservation statement alone. Exactly one query fingerprint matched. The row count did not change during the idle window. No dashboard was scraping during the experiment. With the dashboard enabled, a separate read samples backlog depth and age at most every five seconds.
- **Cross-checks.** For each configuration the script checked all input and output offsets, payload metadata, replay multiplicities and SQL markers. Totals including warm-up were 199 inputs, 181 enriched outputs, 181 marked rows and 182 HTTP requests. Separate [integration tests](verification.md) cover the conflicting replay, lease handling and dashboard queries.

## Reproduce the experiment

To check the saved results, run `pwsh -NoProfile -File ./scripts/compare.ps1` from the project root. This verifies all 540 event rows, nine burst summaries and three idle windows. It needs no external service.

For a fresh run, use the [local prerequisites](../README.md#2-run-the-worker-locally) and a full clone with history. Run sequentially in PowerShell. The example uses new output folders on each invocation.

```powershell
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
$run = Join-Path 'build' ([guid]::NewGuid().ToString('N'))
foreach ($variant in 'Original','Fixed50','Adaptive') {
    pwsh -NoProfile -File ./scripts/benchmark.ps1 -Variant $variant -OutputDir (Join-Path $run $variant)
    if ($LASTEXITCODE) { throw "Benchmark failed for $variant" }
}
pwsh -NoProfile -File ./scripts/compare.ps1 -Root $run
```

`Original` and `Fixed50` extract `59f1c307`. Only `Fixed50` changes the timer in that disposable archive. `Adaptive` extracts the current committed HEAD. The measured application revision was `f8a342b2`. Later versions include additional instrumentation. Keep the printed revision with each new run and compare its measurements separately from the archived CSV files. Uncommitted files are excluded. Add `-Offline` when Maven dependencies and images are cached.

Expect a `PASS` line with counts per configuration and three CSVs in each folder. A ZIP snapshot lacks Git history, but can run the included evidence check. The benchmark creates no AWS resources. The measured setup used JDK 21.0.2 for the build, Maven 3.9.11, PowerShell 7.7, Docker 29.9.3 with Compose 5.7.1, Kafka 4.4.0 and PostgreSQL 17.12. Docker reported 16 virtual CPUs and 15.6 GiB of shared capacity.
