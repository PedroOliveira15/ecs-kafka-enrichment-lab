# Detecting a stalled Kafka partition under continuous traffic

[Português (Brasil)](README.pt-BR.md) · [Worker](../../README.md) · [Spring AI triage](https://github.com/PedroOliveira15/incident-triage-evals-lab/tree/main/docs/partitions) · [Run locally](#generate-a-fresh-case)

**What would have alerted us while a consumer was gone?** The [earlier study](../continuous/README.md) found delayed business effects on transferred partitions even though every run ended with zero lag. This follow-up measures when an independent observer could tell an operator which partitions were stuck.

![Per-partition progress after each Docker exit](detection.svg)

## Results from the first complete series

Two workers shared four input partitions on one local Kafka broker. Each arm used a new Docker network and database. A control ran before each forced exit. A fifth run delayed one record on P0. Across the five runs the verifier checked 95 raw scrapes and 465 one-second evaluations. It also checked all nine Grafana panel queries in every run.

| Scenario | Stall warnings | First joint firing after exit | First clear after last firing | Peak sampled lag by partition, P0 to P3 | Live Spring AI |
| --- | --- | ---: | ---: | --- | --- |
| Control A | None | — | — | 1, 1, 1, 1 | — |
| Worker A exited | P0 and P1 | **10.367 s** | 50.367 s | 99, 99, 0, 0 | [Backlog · 6.045 s](live-1-qwen3.json) |
| Control B | None | — | — | 0, 0, 0, 0 | — |
| Worker B exited | P2 and P3 | **14.927 s** | 49.927 s | 0, 0, 98, 98 | [Backlog · 7.306 s](live-2-qwen3.json) |
| Pause of 3.001 s | None | — | — | 5, 5, 0, 0 | — |

Both alert times met the **20 s local target** and preceded the probe's observation of stable takeover. A separate observation-health warning was firing during **8 evaluation ticks** while the group was starting across these five runs. It carries no diagnosis of a stalled partition. No retained partition produced a stall warning.

**Detection, clearance and inference use distinct measurements.** Both times in the middle columns start at Docker's actual process exit. The first is the Prometheus evaluation with both warnings firing. The second is the first ready, clear evaluation after the last firing. Neither includes alert transport or an operator. The probe also records when it learned of the exit on a separate monotonic clock. The engine column measures a local Java assessment including Qwen3 through Spring AI. It excludes starting that JVM. The alert can clear as soon as commits resume. The verifier separately establishes that the queue drained.

**Every arm** sent 720 fresh readings over 90 seconds, 72 exact replays and one isolated sentinel after warm-up. Each crash happened after the sentinel's Kafka acknowledgment, before its SQL publication marker. The controls and pause yielded 721 outputs each. Each crash yielded **722 outputs and 721 committed effects**. A transactional receipt prevented a second increment for the sentinel. All five runs ended at offsets `[200,199,199,199]` with zero lag, no outstanding outbox rows and no dead letters. These are synthetic readings. The exercise does not measure AWS capacity or guarantee exactly-once delivery.

[Compact results](summary.json) · [Raw observations and workload](results.json) · [Seven replay windows](windows.json) · [Architecture decision](../adr/0003-partition-progress.md)

## Repeat with stricter checks

For a [second series](repeat/summary.json) we made the rule recheck the older interval directly, required the collector to reach the exact final offsets from the probe and limited inherited environment variables for the triage JVM. We used the same workload, sampling interval, threshold and detection budget. The same verifier checks both archives.

| Exit | Stalled | Both firing | Clear after last firing | Java assessment |
| --- | --- | ---: | ---: | ---: |
| A | P0 and P1 | 11.739 s | 51.739 s | [4.833 s](repeat/live-1-qwen3.json) |
| B | P2 and P3 | 15.043 s | 50.043 s | [4.740 s](repeat/live-2-qwen3.json) |

Across both series the **four measured exits** met the 20 s budget. The four healthy controls and two short pauses had zero stall warnings. All ten runs ended with 721 effects and no lag. The range describes this small local study. It is not a production percentile. [Second trace](repeat/results.json) · [Replay windows](repeat/windows.json)

## Where the signal comes from

```mermaid
flowchart LR
    K["Kafka · four input partitions"] --> W["Two Kotlin consumers"]
    W --> D["PostgreSQL + outbox"]
    K -.-> O["Independent Kafka Admin observer"]
    O --> P["Prometheus · 5 s scrapes"]
    P --> R["1 s evaluation · partition warnings"]
    P --> G["Grafana · nine panels"]
    R -.-> X["Capture three fresh snapshots"]
    X --> V["Java v2 policy"]
    V -->|eligible only| A["Rules or local Spring AI"]
    V -->|defer| H["Human review"]
    A --> H
```

1. The [observer](../../src/test/kotlin/dev/pedro/network/PartitionObserver.kt) reads the group's committed offsets and the latest log ends without joining the consumer group. The reads are sequential, so lag can be briefly overstated. Assignment is optional context. The broker may still list a worker after it dies.
2. The [rules](../../monitoring/partitions/rules.yml) require complete positions on all four partitions at three consecutive observations 4–6 s apart. A stalled partition must have a rising end offset in both intervals, no commit movement and a final lag of at least ten records. A missing sample, offset reset or inconsistent position invalidates the window. The [dashboard](../../monitoring/partitions/dashboard.json) keeps unknown data distinct from zero.
3. The [collector](../../scripts/partition_scrapes.py) reads the original samples and firing ticks with a [Prometheus instant query](https://prometheus.io/docs/prometheus/latest/querying/api/#instant-queries) over a range vector. It avoids resampling. During a crash the local harness requests one live decision when the current observations and firing partitions agree. It sends only timestamps, four numeric end and committed offsets per scrape and a health flag. It never passes the expected owner, alert text, Kafka messages or the test label.
4. The [Java policy](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/src/main/java/dev/pedro/triage/PartitionTriage.java) recomputes the affected set before consulting an engine. It checks freshness again after inference. Only one fixed symptom goes to the model. `QUEUE_BACKLOG` is a read-only checklist for a human. Ambiguous or expired results remain `REVIEW`. The model cannot kill a worker or alter assignments.
5. The [verifier](../../scripts/check_partitions.py) independently reconciles the workload, original ownership and alert timeline. It rejects early or late warnings, stale or missing evidence, and incomplete final positions. It allows up to 4 s for rule ingestion. The [chart script](../../scripts/plot_partitions.py) recomputes the figure from verified data.

For example, in the [first live observation](live-1.json) P0 advanced from 4 to 15 to 26 while its committed offset stayed at 4. P2 advanced from 3 to 14 to 25 and its commits followed. One incident therefore warrants a P0 warning and none for P2. The second active partition was P1.

## Check the evidence offline

Install Git and Python 3.10+. Use `python` on Windows if `python3` is unavailable. From a fresh terminal run the following commands. The Python checks use the standard library only.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
python3 -B -m unittest discover -s scripts -p "test_*.py"
python3 -B scripts/check_partitions.py docs/partitions/results.json --live qwen3
python3 -B scripts/check_partitions.py docs/partitions/repeat/results.json --live qwen3
python3 -B scripts/plot_partitions.py --check
```

Expect 52 passing Python tests, five `PASS` lines for each complete series and a chart match. Here `--live qwen3` **validates previously recorded live inputs and outputs** against the timeline and their SHA-256 digests. It makes no model calls.

## Generate a fresh case

Install JDK 21, Maven 3.9+, PowerShell 7.4+ and Docker with Linux containers and Compose v2. Start local Docker. From the directory containing `pom.xml`, choose one command. The first run needs internet for dependencies and images.

```sh
# One pair with worker A and an independent three-second pause
pwsh -NoProfile -File ./scripts/partitions.ps1 -Worker worker-a

# Full series with both workers and the pause
pwsh -NoProfile -File ./scripts/partitions.ps1
```

The script runs the JVM suite and `promtool`, starts fresh services, and stops only a verified disposable worker at the ACK barrier. Each run sends traffic for at least 90 s, plus startup and teardown. A complete series takes several minutes. Use `-Python python3.12` to select an interpreter and `-SkipBuild` only after a successful build. `-SkipPause` omits the separate pause. The script prints `Verified partition evidence` and a new `target/partitions-<id>` path. A failed run leaves no verified `results.json` at that path. Temporary stacks are removed on exit.

### Add live Spring AI triage

From the worker repository, clone the companion into an unused sibling directory, or use your existing reviewed local build. This JAR runs as your user. The default engine in these commands is deterministic.

```sh
git clone https://github.com/PedroOliveira15/incident-triage-evals-lab.git ../incident-triage-evals-lab
mvn -f ../incident-triage-evals-lab/pom.xml -B -ntp -C "-DfailIfNoTests=true" clean verify
pwsh -NoProfile -File ./scripts/partitions.ps1 -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar
```

For local inference start Ollama, run `ollama pull qwen3:4b-instruct` and append `-TriageEngine qwen3` to the final command. Warm the model with the [seven-window replay](https://github.com/PedroOliveira15/incident-triage-evals-lab/tree/main/docs/partitions) first. Set `TRIAGE_OLLAMA_PORT` only for a custom loopback port. A slow response can expire after ten seconds of sample age. A failed call fails verification without silently changing engines. The result directory also contains `live-1.json`, `live-2.json` and the engine reports. No AWS account, cloud model or paid key is needed.

## What this misses

A long batch can resemble a stall. Slow consumers that still commit may escape the rule. Idle partitions provide no evidence. These are a few correlated observations on one broker. The five-second cadence and ten-record threshold require validation against a real workload. Check [the operator guide](../operations.md#act-on-a-partition-warning) before interpreting a warning.
