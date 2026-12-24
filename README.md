# ECS Kafka Enrichment Lab

**English** · [Português (Brasil)](README.pt-BR.md)

[![ECS Kafka CI](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml/badge.svg?branch=main&event=push)](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml)

What happens when a network inventory API fails after a Kafka consumer has saved a reading? This **Kotlin and Spring Boot** worker retries the lookup, preserves the original measurement and publishes the enriched result through a PostgreSQL outbox. Java 21 defines the event contract. Terraform describes the ECS Fargate target.

**Reproduced locally** · A real Kafka broker received an event, an identical replay and a conflicting replay. The HTTP fixture returned 503 and then 200. PostgreSQL retained **one reading** and Kafka received **one enriched event** plus a reference to the conflict.

[Consumer](src/main/kotlin/dev/pedro/network/ReadingConsumer.kt) · [Publisher](src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) · [Test evidence](docs/verification.md) · [Security boundaries](SECURITY.md)

```mermaid
flowchart LR
    K["network.readings.v1"] --> C["Kotlin · Spring Boot"]
    C -->|1| R["PostgreSQL · reading"]
    C -->|2| H["Device directory API"]
    C -->|3| T["Transaction · update + outbox"]
    T --> P["Publisher"]
    P --> O["network.enriched.v1"]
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

The [script](scripts/verify.ps1) builds the JAR, runs **16 JUnit tests** and starts Kafka, PostgreSQL, a [synthetic directory](fixtures/directory.py) and the packaged worker on a private Docker network. It queries both output topics, checks their offsets, reads the database and counts HTTP calls. It removes its own containers and volumes on exit.

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
```

To run only the Java and Kotlin build and unit tests, use `mvn -B -ntp -C "-DfailIfNoTests=true" clean verify`. To verify that build with Docker, run `pwsh -NoProfile -File ./scripts/verify.ps1 -SkipBuild`.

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
2. The worker inserts the reading if the ID is new. A completed replay skips the lookup. Reusing the ID with different data preserves the first value and sends a topic, partition and offset to the failure topic after retries.
3. The HTTP lookup runs outside the database transaction. A conditional update and an [outbox insert](src/main/resources/schema.sql) commit together. The publisher leases the row, waits for Kafka to acknowledge it and then records publication.

**Delivery semantics.** A crash after Kafka accepts the event and before the database records the acknowledgment can cause redelivery. Consumers must deduplicate by `eventId`. The [transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) keeps the database change and the intent to publish in the same transaction.
