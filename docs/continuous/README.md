# Kafka recovery with a continuous stream of readings

[Português (Brasil)](README.pt-BR.md) · [Decision record](../adr/0002-continuous-traffic.md) · [Raw observations](results.json) · [Derived measurements](summary.json) · [Reproduce](#reproduce)

**All six runs ended with zero lag. During recovery, latency depended on the partition.** On reassigned partitions, the median p95 was **45.062 s** after a crash and **0.413 s** for the same IDs in healthy controls. Partitions that stayed with the surviving worker had a median p95 of **0.411 s** in crash runs. I measured three matched pairs locally.

![Input lag across three worker crashes and the p95 time to a first committed effect compared with matched controls.](traffic.svg)

## Which readings were delayed?

In each crash I grouped the partitions by their owner immediately before the worker stopped. **Reassigned** partitions belonged to that worker. **Retained** partitions stayed with the survivor. For each group I selected fresh IDs first sent between the observed exit and the first observation of stable survivor ownership. I then looked up exactly those IDs in the control.

The latency clock starts just before the first producer send and stops when the downstream PostgreSQL transaction returns successfully. Each row reports seconds for its own cohort. The headline uses the median of the three p95s, with no pooling.

| Pair | Reassigned | IDs | Control p95 | Crash p95 | Retained IDs | Control p95 | Crash p95 |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 + 1 | 188 | 0.413 | 45.314 | 188 | 0.413 | 0.411 |
| 2 | 0 + 1 | 182 | 0.415 | 43.736 | 182 | 0.413 | 0.416 |
| 3 | 0 + 1 | 188 | 0.388 | 45.062 | 188 | 0.387 | 0.400 |

**Operational decision.** I would check the input group's ownership and offsets first. Sampled lag reached 106 records on a reassigned partition and at most 3 on retained partitions. A reading waiting for an input consumer has no outbox row yet. Polling that table faster cannot process it. [Follow the diagnostic steps](../operations.md#a-reading-is-late-during-worker-recovery).

## What recovered, and when?

The same exit does two things. Kafka must assign the missing input partitions. Separately, an already visible output can be published again once its 45-second outbox lease expires. The two events can occur in either order.

| Pair | Stopped | Ownership (s) | SQL marker (s) | Peak control lag | Peak crash lag P0 / P1 / P2 / P3 | Commits (s) | Effects (s) |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |
| 1 | worker-a | 46.934 | 44.067 | 1 | 105 / 106 / 3 / 3 | 1.737 | 1.739 |
| 2 | worker-a | 45.872 | 43.727 | 1 | 102 / 103 / 1 / 1 | 1.100 | 1.091 |
| 3 | worker-a | 46.649 | 44.249 | 1 | 103 / 104 / 2 / 2 | 1.932 | 1.625 |

- **Ownership** runs from the probe observing the exit in SQL to observing the survivor alone in a stable group with all four partitions. Both observations use the probe's monotonic clock.
- **SQL marker** runs from Docker's process exit timestamp to the retry's PostgreSQL transaction timestamp. It refers only to the isolated reading. The lease started before the worker stopped. This marker does not measure disk flush or downstream completion.
- **Peak lag** is the largest sampled log end minus the group's committed offset, in records. The control column gives the largest value across its four partitions. The observer reads commits before log ends, so arrivals between reads may affect a sample and spikes between observations may be missed.
- **Commits** and **effects** are the longest additional waits across partitions after observed takeover. Freeze the next input offset after all sends acknowledged by that point on each partition. Track when the group reaches that mark and when every corresponding stream ID has a committed effect. An already satisfied condition takes zero additional time. Later traffic continues.

The median observed ownership interval was 46.649 s. The median additional wait for all effects in the fixed backlog was **1.625 s**. The producer continued to send after those effects were confirmed in every run.

## What prevented a false pass?

Each run warmed up all four input partitions and applied four excluded readings. The first HTTP request returned 503 and the retry succeeded. The test then isolated `fail-0001`. The output consumer committed its first effect before the timed stream started. Only a publisher holding the live, unconfirmed first attempt could reach the crash gate. The host checked the local Docker endpoint, project, label, name, full container ID and exit status. The gate selected the publisher dynamically. It happened to be `worker-a` in all three original crashes, so this series exercises a single direction of takeover.

At each of 180 half-second ticks the producer offered four new readings, one per partition. Every tenth tick also repeated the first four IDs of the block. All runs used seed `4217`, the same schedule and an independent, bounded producer. The consumer read outputs continuously without joining the workers' input group.

| Run | Measured inputs | Unique IDs | Output records | Receipts | Increments | Final lag | Pending / quarantined |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Each control | 793 | 721 | 721 | 721 | 721 | 0 / 0 / 0 / 0 | 0 / 0 |
| Each crash | 793 | 721 | 722 | 721 | 721 | 0 / 0 / 0 / 0 | 0 / 0 |

The 793 inputs include the sentinel, 720 fresh readings and 72 exact replays. The interrupted output appears twice at distinct offsets. The [inbox](../../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) inserts a receipt and increments the counter in one transaction. That guarantee holds for the stored effect while the receipt is retained.

| Pair | New IDs sent and acknowledged inside the window, P0 / P1 / P2 / P3 | Sentinel output offsets | Complete control samples | Complete crash samples | New IDs sent after both checks, P0 / P1 / P2 / P3 |
| --- | --- | --- | ---: | ---: | --- |
| 1 | 94 / 94 / 94 / 94 | 4, 189 | 182/182 | 182/182 | 79 / 78 / 81 / 81 |
| 2 | 91 / 91 / 91 / 91 | 4, 191 | 182/182 | 182/182 | 81 / 81 / 83 / 83 |
| 3 | 94 / 94 / 94 / 94 | 4, 189 | 182/182 | 182/182 | 81 / 79 / 82 / 82 |

The probe recorded **1092 complete slots out of 1092**. The largest gap between samples was 585.6 ms. Maximum producer schedule slip was 17.3 ms. Each partition received and acknowledged between 91 and 94 fresh IDs inside the observed recovery interval across the three crashes.

<details>
<summary>Per-partition timings, data format and rejection criteria</summary>

Times are seconds. The control column uses matched IDs. The remaining latency columns describe the crash. The mark includes replays and is expressed as a next offset.

| Pair | Part. | Ownership | IDs | Control p95 | p50 | p95 | Max | Peak lag | Mark | Commits | Effects |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | P0 | Reassigned | 94 | 0.412 | 24.150 | 45.235 | 47.231 | 105 | 109 | 1.238 | 0.988 |
| 1 | P1 | Reassigned | 94 | 0.413 | 24.917 | 45.812 | 47.784 | 106 | 108 | 1.737 | 1.739 |
| 1 | P2 | Retained | 94 | 0.411 | 0.224 | 0.411 | 0.444 | 3 | 108 | 0.236 | 0.066 |
| 1 | P3 | Retained | 94 | 0.416 | 0.224 | 0.412 | 0.446 | 3 | 108 | 0.236 | 0.067 |
| 2 | P0 | Reassigned | 91 | 0.415 | 23.302 | 43.736 | 45.733 | 102 | 107 | 1.100 | 0.627 |
| 2 | P1 | Reassigned | 91 | 0.416 | 23.784 | 44.081 | 46.056 | 103 | 106 | 1.100 | 1.091 |
| 2 | P2 | Retained | 91 | 0.413 | 0.222 | 0.415 | 0.431 | 1 | 106 | 0.099 | 0.000 |
| 2 | P3 | Retained | 91 | 0.415 | 0.223 | 0.416 | 0.432 | 1 | 106 | 0.099 | 0.000 |
| 3 | P0 | Reassigned | 94 | 0.387 | 23.825 | 44.756 | 46.752 | 103 | 108 | 0.931 | 0.931 |
| 3 | P1 | Reassigned | 94 | 0.389 | 24.631 | 45.548 | 47.519 | 104 | 107 | 1.932 | 1.625 |
| 3 | P2 | Retained | 94 | 0.386 | 0.237 | 0.399 | 0.417 | 2 | 107 | 0.432 | 0.176 |
| 3 | P3 | Retained | 94 | 0.389 | 0.238 | 0.403 | 0.418 | 2 | 107 | 0.432 | 0.178 |

- `sends` rows contain the numeric ID, partition, offset, first-send or replay time and observed ACK time, in schedule order. `commitsUs[0]` belongs to ID 2. Replays do not reset this clock. The sentinel has its own output offsets.
- `samples` rows contain time, four end positions and four committed positions. The clock starts just after the gate is armed or after the control's sentinel is confirmed. Probe timestamps use microseconds. SQL and Docker intervals ending in `Ms` use milliseconds. The offline check calculates p95 by nearest rank and the median by averaging the middle pair when needed.
- `output`, `receipts` and `effects` each hold one multiplicity per ID, starting at the sentinel. The [probe](../../src/test/kotlin/dev/pedro/network/FailoverTrafficProbe.kt) compares stored payloads, rows, effects and every expected ID. The [verifier](../../scripts/check_continuous.py) independently rebuilds the input plan, its digest and expected offsets.
- Reject a missing or misordered delivery, a schedule slip above two seconds, an ACK after 92 seconds, an incomplete effect or a healthy control still draining after 92 seconds. Require fresh sends with ACKs inside the observed window on all four partitions, plus new arrivals after both checks. A control must pass before its crash starts.
- Sample nominally every 500 ms. Require at least 95% complete slots overall and across the whole half-second intervals in the observed window, at least one complete observation inside it, and no gap over two seconds between usable positions on a partition. Missing slots or unknown positions break the affected chart line. These are local experiment validity checks.

</details>

## What if the other worker stops?

I repeated the one-pair guide in a [clean clone of 2182ab55](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/2182ab55888db0b0f491dbc0238240fe92355838). This time `worker-b` published the interrupted reading. When it stopped, `worker-a` took over P2 and P3. **The delay moved from P0 and P1 to P2 and P3.** The [additional pair](reproduction.json) is separate from the three pairs in the chart and the headline medians.

| Partitions | IDs | Control p95 | Crash p95 | Peak lag per partition |
| --- | ---: | ---: | ---: | ---: |
| P2 + P3 · reassigned | 176 | 0.197 s | 42.601 s | 99 / 100 |
| P0 + P1 · retained | 176 | 0.198 s | 0.409 s | 1 / 1 |

Each partition received 88 new IDs during the observed recovery interval. The probe first observed the survivor with all four partitions after 43.952 s. The crash produced 722 outputs and 721 increments, one per ID. Both runs finished at zero lag. The gate selects the publisher at runtime, so another run may stop either worker. One additional pair checks the other direction without establishing equal performance in both directions.

## Reproduce

Follow [download and setup](../../README.md#1-download-the-project). With Python 3.10+ alone, run these commands from the repository root. On Windows, use `python` or your Python executable if needed.

```sh
python3 -B scripts/check_continuous.py docs/continuous/results.json
python3 -B scripts/check_continuous.py docs/continuous/reproduction.json --pairs 1
python3 -B scripts/plot_continuous.py docs/continuous/results.json --check docs/continuous/traffic.svg
```

For fresh observations, add JDK 21, Maven 3.9+, PowerShell 7.4+ and Docker with Linux containers. The full experiment runs six independent stacks sequentially. The 90-second streams alone take nine minutes. Startup, warm-up and cleanup add time.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/continuous.ps1 -Pairs 3
python3 -B scripts/check_continuous.py target/continuous.json --summary target/summary.json
python3 -B scripts/plot_continuous.py target/continuous.json --output target/traffic.svg
```

Expect `PASS | Continuous traffic | 3 matched pairs`. Open the SVG in a browser. The [one-pair guide](../../README.md#keep-traffic-flowing-during-recovery) is faster. CI rechecks the archive and runs a fresh pair separately. Captured files stay under `target/`.

## Scope

I recorded the three original pairs locally on 26 Dec 2026 UTC at [74e41faf](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/74e41faf2036f8e51887554557de6469fccb8f0a). The published verifier additionally checks sampling coverage and the host promotes only complete results. The underlying workload and probe are unchanged. The original [quiet failover study](../failover/README.md) remains separate.

The build used JDK 21.0.2, Maven 3.9.11, PowerShell 7.7.0 and Python 3.12.16. Docker 29.9.3 with Compose 5.7.1 reported 16 virtual CPUs and 15.6 GiB. The [pinned images](../../compose.yaml) ran one Kafka 4.4.0 broker, PostgreSQL 17.12 and a synthetic HTTP service. Trials were ordered control then crash. Timing includes client overhead and observer polling. This small sample cannot establish a production SLO, ECS recovery time or broker availability. No AWS resources or model calls were involved.
