# ECS Kafka Enrichment Lab

**English** · [Português (Brasil)](README.pt-BR.md)

[![ECS Kafka CI](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml/badge.svg?branch=main&event=push)](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml)

This **Kotlin and Spring Boot** service enriches telecom readings from Kafka over HTTP, stores them in PostgreSQL and publishes the result from a transactional outbox. Java 21 defines the contract. Terraform models ECS Fargate.

**Can we roll back a reader after changing a Kafka event?** The old JAR rejects the optional timestamp. In the first local trial, 37 of 480 readings exceeded five seconds when a test candidate stalled. Replacing it with a compatible reader preserved **one effect for each of the 480 IDs**. The two controls had no readings over budget. [Inspect the timeline](docs/rollout/README.md) · [Run the rollout](#roll-back-a-reader-under-load) · [Read the decision](docs/adr/0004-compatible-rollout.md).

**Which partitions stopped making progress?** Across four local worker exits, Prometheus flagged just the two affected partitions in **10.367–15.043 s**. Four healthy controls and two three-second pauses produced no stall warnings. Spring AI suggested a backlog checklist in each incident. All ten runs finished with zero lag and 721 unique effects. [Inspect the evidence](docs/partitions/README.md) · [Reproduce it](#detect-a-stalled-input-partition) · [Review the architecture](docs/adr/0003-partition-progress.md).

**Continuous traffic during a crash** · The queue was empty at the end of all six local runs. For fresh readings on reassigned partitions, the median p95 time to a committed effect was **45.062 s** during recovery and **0.413 s** for the same IDs in healthy controls. Each crash produced 722 outputs and 721 counter increments. [See the chart and measurements](docs/continuous/README.md) · [Run a pair](#keep-traffic-flowing-during-recovery).

**Local burst benchmark** · Median burst p95 fell from **28.941 s to 884 ms**. The adaptive worker made **60 idle claims per minute**, down from 120. Shortening the fixed delay to 50 ms produced 1,177. Each variant produced **180 unique outputs from 198 inputs**. A burst included 60 new IDs and six identical replays.

**Recovery after a Kafka acknowledgment** · PostgreSQL rolled back the first publication marker. A retry placed the same reading at offsets **35 and 36**. The consumer incremented its counter **once**, even after reading the first offset again. [Inspect all six checkpoints](docs/recovery.md).

**Two workers, four input partitions** · After a forced exit, the surviving worker processed new readings on the lost partitions. Across three local crash runs, each had **1,001 output records and 1,000 committed effects**. The matching controls each had 1,000 of both. [Review the measurements](docs/failover/README.md) · [Read the decision](docs/adr/0001-worker-failover.md).

**Spring AI triage** · A read-only Prometheus capture feeds the [Incident Triage Lab](https://github.com/PedroOliveira15/incident-triage-evals-lab). It distinguishes quarantined readings from a directory timeout. Post-acknowledgment failures and overlapping signals go directly to human review. [Reproduce the integration](docs/telemetry.md).

[Measurements and raw data](docs/benchmark.md) · [Operating guide](docs/operations.md) · [Integration evidence](docs/verification.md) · [Security boundaries](SECURITY.md)

The [publisher](src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) leases up to **16 rows** per claim. It waits 5 ms after productive work and backs off to 1 s when idle. A fresh reading can wait for the next poll before publication and confirmation add their own latency. A failed HTTP lookup and a conflicting replay have separate [recovery checks](docs/verification.md).

```mermaid
flowchart LR
    K["network.readings.v1"] --> C["Kotlin · Spring Boot"]
    C -->|1| R["PostgreSQL · reading"]
    C -->|2| H["Device directory API"]
    C -->|3| T["Transaction · update + outbox"]
    T --> P["Batch publisher · up to 16"]
    P --> O["network.enriched.v1"]
    O -.-> I["Test consumer · receipt + counter"]
    P -.->|Micrometer| M["Prometheus"]
    K -.-> B["Read-only offsets · two-worker lab"]
    B -.-> M
    M -.-> G["Grafana"]
    M -.-> W["3 scrapes · counters or offsets"]
    W -.-> A["Rules or local Spring AI"]
    A -.-> D["Human review"]
    C -->|Retries exhausted| F["network.failed.v1"]
```

## 1. Download the project

[Download the ZIP](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/archive/refs/heads/main.zip), extract it and open a terminal in `ecs-kafka-enrichment-lab-main`. If you use Git, run these commands.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
```

## 2. Run the worker locally

Install **JDK 21**, **Maven 3.9+**, **PowerShell 7.4+** and **Docker with Linux containers and Compose v2+**. Open a terminal in the directory containing `pom.xml`. Check that Maven uses JDK 21. The first run downloads libraries and container images. You need no AWS account or external API key.

```sh
java -version
mvn -version
docker compose version
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1
```

The [script](scripts/verify.ps1) builds the JAR, runs **94 JUnit tests** and starts Kafka, PostgreSQL, a [synthetic directory](fixtures/directory.py) and the packaged worker on a private Docker network. It checks topic offsets, HTTP calls, publication groups and lease expiry. The first case creates one output. A separate SQL fixture adds 34 records to exercise batching. The final check injects two database failures, reopens the consumer and compares `target/recovery.tsv` with the [recorded trace](docs/recovery.tsv). The script removes its own containers and volumes on exit.

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
PASS | Metrics | 4 nonempty claims | 1 active lease | bounded labels and GET only
PASS | Backlog | 16 + 16 + 1 rows | expired lease reclaimed | active lease respected | 35 unique outputs
PASS | Inbox controls | 2 distinct IDs counted | conflicting ID rejected
PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending
```

To run only the Java and Kotlin build and unit tests, use `mvn -B -ntp -C "-DfailIfNoTests=true" clean verify`. To verify that build with Docker, run `pwsh -NoProfile -File ./scripts/verify.ps1 -SkipBuild`.

### Roll back a reader under load

With **Python 3.10+** and a ZIP or clone, check the recorded trials from the project root. Use `python` on Windows if `python3` is unavailable. For a fresh run, use a **full Git clone** so the script can build the exact pre-change reader. Run the two commands below separately.

```sh
python3 -B scripts/check_rollout.py docs/rollout/results.json
pwsh -NoProfile -NonInteractive -File ./scripts/rollout.ps1
```

Expect `A | original accepted | extended rejected`, then B accepting both forms. Each of the three fresh runs must report `480 effects`. Only the delayed candidate should trigger rollback. Before a planned stop, the outgoing test worker stops claiming rows and finishes its own publications. The failed worker still exits by force. The harness [checks which ACK caused the trigger](docs/rollout/README.md#how-we-ruled-out-a-pre-existing-delay), then verifies the migration, retained record, timestamps, replay policy and quarantine pointers before writing `target/rollout.json`. [Reproduce the study](docs/rollout/README.md#reproduce-the-study) or [review the rollback procedure](docs/operations.md#roll-back-a-reader-under-load).

### Test a worker crash

Install **Python 3.10+** in addition to the tools above. From the project root, verify the saved study offline, then run a fresh control and crash. On Windows use `python` if `python3` is unavailable. To select another interpreter, append `-Python /path/to/python` to the PowerShell command.

```sh
python3 -B scripts/check_failover.py docs/failover/results.json
pwsh -NoProfile -NonInteractive -File ./scripts/failover.ps1 -Pairs 1
```

Expect `PASS | Failover | 1 matched pair`, zero lag on all four input partitions and one effect per ID. The script stops only the disposable worker parked after the Kafka ACK. Omit `-Pairs 1` for the [three-pair study](docs/failover/README.md). Each run uses a fresh private stack and writes the latest completed pairs to `target/failover.json`. The archived file stays unchanged.

### Keep traffic flowing during recovery

Use the prerequisites above plus **Python 3.10+**. From the directory with `pom.xml`, check the three archived pairs and their chart offline with Python alone. On Windows, replace `python3` with `python` or your Python executable.

```sh
python3 -B scripts/check_continuous.py docs/continuous/results.json
python3 -B scripts/plot_continuous.py docs/continuous/results.json --check docs/continuous/traffic.svg
```

For a fresh control and crash, start Docker and run the commands below. Each arm sends 720 new readings over 90 seconds, 72 exact replays and one isolated reading before the stream. Allow a few extra minutes for builds, warm-up and cleanup. Use `-Python /path/to/python` if needed.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/continuous.ps1 -Pairs 1
python3 -B scripts/check_continuous.py target/continuous.json --pairs 1 --summary target/summary.json
python3 -B scripts/plot_continuous.py target/continuous.json --pairs 1 --output target/traffic.svg
```

Expect `PASS | Continuous traffic | 1 matched pair`, 721 committed effects per run and zero final lag on all four partitions. The script checks the control before stopping one verified worker in the crash run. Only complete series get the final filename. Open `target/traffic.svg` in a browser. For the three-pair study, omit `-Pairs 1` and both `--pairs 1` arguments. [Read the results and coverage rules](docs/continuous/README.md).

### Detect a stalled input partition

Use Python 3.10+ to verify five saved runs and the [chart](docs/partitions/detection.svg) offline. Replace `python3` with `python` on Windows if needed. The first command validates the saved model reports without loading a model.

```sh
python3 -B scripts/check_partitions.py docs/partitions/results.json --live qwen3
python3 -B scripts/plot_partitions.py --check
```

For a fresh control, worker exit and short pause, start local Docker and use the build tools above.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/partitions.ps1 -Worker worker-a
```

Expect three `PASS` results with 721 effects each and a new `target/partitions-*/results.json`. Omit `-Worker worker-a` for both exits. The [walkthrough](docs/partitions/README.md) adds live triage with a local JAR, explains the 20 s detection budget and separates telemetry warnings from stalls.

### Observe a reading with Spring AI

With both repositories in sibling folders, build the triage JAR and run the integration from this repository. The default uses local rules. The [walkthrough](docs/telemetry.md) also covers Qwen3, the six-window replay and interactive observations.

```sh
git clone https://github.com/PedroOliveira15/incident-triage-evals-lab.git ../incident-triage-evals-lab
mvn -f ../incident-triage-evals-lab/pom.xml -B -ntp -C "-DfailIfNoTests=true" clean verify
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar
```

Skip the clone if you already have the second project. Expect `Observation | rules-v1 | QUARANTINE | DEAD_LETTER | human review required`.

### Inspect the dashboard

```sh
pwsh -NoProfile -File ./scripts/verify.ps1 -Monitoring Explore
```

Open the temporary Grafana URL shown in the terminal. Sign in as `lab` using the password printed for that run. Type `b` in the terminal to send another 60 readings. Press Enter at the prompt to remove the stack. Only Grafana binds a random port on `127.0.0.1`. To test the eight panels and fifteen queries without an interactive session, use `-Monitoring Check`. CI runs that mode. The interactive `Explore` mode keeps the dashboard at its initial baseline and skips the final fault injections.

### Check the benchmark

```sh
pwsh -NoProfile -File ./scripts/compare.ps1
```

This command checks all 540 recorded event rows against the summary files without starting Docker. To generate fresh samples, follow the [three-run experiment](docs/benchmark.md#reproduce-the-experiment) using a full Git clone. Timing varies by machine. The CI checks the recorded arithmetic and delivery contract independently of machine speed.

## 3. Verify the infrastructure

Install [Terraform](https://developer.hashicorp.com/terraform/install) 1.9 or later in the 1.x series. CI uses 1.17.3. Run these commands from the project root. Initialization downloads the provider selected by the [lock file](infra/.terraform.lock.hcl).

```sh
terraform -chdir=infra fmt -check -recursive
terraform -chdir=infra init -backend=false -input=false -lockfile=readonly
terraform -chdir=infra validate
terraform -chdir=infra test -no-color
```

The [tests](infra/tests/safety.tftest.hcl) use a [mock AWS provider](https://developer.hashicorp.com/terraform/language/tests/mocking) with `command = plan`. They require no credentials. The [read-only workflow](.github/workflows/verify.yml) runs on pushes and pull requests to `main` and on manual dispatch. Do not run `terraform apply` to try this lab. Provisioning real resources can incur charges.

Expect **6 passed, 0 failed**. The [Fargate service](infra/worker.tf) starts with zero tasks. Its execution role references Secrets Manager, ECR and CloudWatch. The application role has no AWS API permissions. No live AWS deployment was tested.

## 4. Follow a reading

```json
{"eventId":"evt-07","deviceId":"ont-07","latencyMs":325}
```

1. The [Java record](src/main/java/dev/pedro/network/Reading.java) validates the input, normalizes the device to `ONT-07` and keeps the business key `evt-07`. A latency of at least 250 ms means `DEGRADED` under this sample policy.
2. The worker inserts the reading if the ID is new. A completed replay skips the lookup. Reusing the ID with a different device or latency preserves the first value and sends a topic, partition and offset to the failure topic after retries.
   An optional UTC `observedAt` records the device time. A replay never overwrites the first value, including an unknown time. A different supplied timestamp increments a conflict counter. The [output format](docs/adr/0004-compatible-rollout.md) stays unchanged.
3. The HTTP lookup runs outside the database transaction. A conditional update and an [outbox insert](src/main/resources/schema.sql) commit together. The publisher claims a bounded batch. It records only acknowledged sends with an unexpired, matching lease attempt.

**Delivery semantics.** A crash after Kafka accepts the event and before the database records the acknowledgment can cause redelivery. The [example consumer](src/test/kotlin/dev/pedro/network/ReadingInbox.kt) records the `eventId` and counter change in one transaction before committing the offset. This protects the local database effect. The [transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) keeps the database change and the intent to publish in the same transaction.
