# Local verification · 24 Dec 2026 UTC

The [verification script](../scripts/verify.ps1) started a fresh Compose project with one real Kafka broker, one partition per topic, PostgreSQL and a deterministic HTTP fixture. It ran the packaged Spring Boot application.

| Check | Observed |
| --- | --- |
| [Java contract](../src/test/java/dev/pedro/network/ReadingTest.java) | 8 passed |
| [Directory safeguards](../src/test/java/dev/pedro/network/DeviceDirectoryTest.java) | 8 passed |
| [Terraform mock plans](../infra/tests/safety.tftest.hcl) | 6 passed |
| End-to-end scenario | Both checks below passed |

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
```

## Input and observations

| Offset in `network.readings.v1` | Measurement for `evt-07` | Result |
| --- | --- | --- |
| 0 | 325 ms | GET `/devices/ONT-07` returned 503 and then 200. The enriched event carried `MG`, `NOC-SOUTH` and `DEGRADED`. |
| 1 | 325 ms | No second reading or additional directory call. |
| 2 | 110 ms | The original measurement stayed at 325 ms. The failure topic contained `network.readings.v1:0:2`. |

Final offsets on the fresh topics were 3 for input, 1 for enrichment and 1 for failure. The SQL check returned `evt-07|ONT-07|325|NOC-SOUTH|t`. The last field means that the outbox row had a publication timestamp.

The Terraform checks cover private networking, zero tasks, non-root execution, secret references, pinned image digests, HTTPS, PostgreSQL certificate verification and subnet count. No broker failover, crash during publication or real AWS permissions were tested.

[Run the checks](../README.md#2-run-the-worker-locally) · [Como executar](../README.pt-BR.md#2-execute-o-serviço-localmente)
