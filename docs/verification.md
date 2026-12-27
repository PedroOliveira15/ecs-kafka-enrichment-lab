# Local verification · 27 Dec 2026 UTC

The [verification script](../scripts/verify.ps1) starts a fresh Compose project with a real Kafka broker, one partition per topic, PostgreSQL and an HTTP fixture. Use `-Monitoring Check` to include the Prometheus and Grafana integration. These checks run in [CI](../.github/workflows/verify.yml). The separate [performance experiment](benchmark.md) records timings on a local machine.

| Check | Observed |
| --- | --- |
| [Java contract](../src/test/java/dev/pedro/network/ReadingTest.java) | 11 passed |
| [Replay and timestamp conflicts](../src/test/kotlin/dev/pedro/network/ReadingReplayTest.kt) | 3 passed |
| [Rollout workload and first effects](../src/test/kotlin/dev/pedro/network/RolloutTrafficTest.kt) | 11 passed |
| [Release and reversal conditions](../src/test/kotlin/dev/pedro/rollout/RolloutGateTest.kt) | 6 passed |
| [Per-worker publication drain](../src/test/kotlin/dev/pedro/rollout/PublicationDrainTest.kt) | 8 passed |
| [Archived trial reconciliation](../scripts/test_rollout.py) | 15 Python tests passed |
| [Rollback chart](../scripts/test_plot_rollout.py) | 3 Python tests passed |
| [Contract upgrade](rollout/README.md) | Real A and B parsers, blocked migration, mixed readers, 480 timed effects per arm, three safe replays and three invalid controls per arm |
| [Directory safeguards](../src/test/java/dev/pedro/network/DeviceDirectoryTest.java) | 8 passed |
| [Polling policy](../src/test/kotlin/dev/pedro/network/OutboxPolicyTest.kt) | 7 passed |
| [Batched Kafka sends](../src/test/kotlin/dev/pedro/network/BatchSenderTest.kt) | 4 passed |
| [Publisher and metrics](../src/test/kotlin/dev/pedro/network/OutboxPublisherTest.kt) | 7 passed |
| [Worker telemetry](../src/test/kotlin/dev/pedro/network/WorkerMetricsTest.kt) | 2 passed |
| [Prometheus exporter](../scripts/test_prometheus_windows.py) | 7 Python checks passed |
| [Downstream receipt validation](../src/test/kotlin/dev/pedro/network/ReadingInboxTest.kt) | 3 passed |
| [Terraform mock plans](../infra/tests/safety.tftest.hcl) | 6 passed |
| [ACK barrier, selected publisher and pause](../src/test/kotlin/dev/pedro/failover/FailoverWorkerTest.kt) | 10 passed |
| [Independent input observer](../src/test/kotlin/dev/pedro/network/PartitionObserverTest.kt) | 5 passed |
| [Partition samples and trace verification](../scripts/test_partitions.py) | 19 Python tests passed |
| [Prometheus partition rules](../monitoring/partitions/rule-tests.yml) | 6 scenarios with 45 assertions, counted separately |
| [Per-partition incident study](partitions/README.md) | Each series uses two control and crash pairs, a short pause, four partitions and nine dashboard panels. |
| [Workload and per-ID reconciliation](../src/test/kotlin/dev/pedro/network/FailoverWorkloadTest.kt) | 3 passed |
| [Offline failover verifier](../scripts/test_check_failover.py) | 8 Python checks passed |
| [Continuous workload, inbox observer and schedule](../src/test/kotlin/dev/pedro/network/FailoverTrafficTest.kt) | 6 JUnit tests passed |
| [Continuous timing and coverage checks](../scripts/test_check_continuous.py) | 15 Python tests passed |
| [Chart generation and missing data](../scripts/test_plot_continuous.py) | 3 Python tests passed |
| [Host safety](../scripts/test-failover-safety.ps1) | 7 simulated cases. All six refusal paths sent zero signals. |
| [Continuous traffic](continuous/README.md) | Three healthy controls and three worker exits. Each run reconciled 721 IDs and ended at zero lag. |
| [Opposite worker exit](continuous/README.md#what-if-the-other-worker-stops) | A separate control and crash in a clean clone. The delay moved to P2 and P3. Each ID still incremented the counter once. |
| [Two-worker recovery](failover/README.md) | Three control and three crash runs. All four input partitions caught up in each run. |
| Docker integration | HTTP recovery, duplicate and conflict handling, leases, batch size, metrics and dashboard queries passed |
| [Post-acknowledgment recovery](recovery.md) | Kafka offsets 35 and 36, one receipt, one increment and zero pending entries |

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
PASS | Metrics | 4 nonempty claims | 1 active lease | bounded labels and GET only
PASS | Backlog | 16 + 16 + 1 rows | expired lease reclaimed | active lease respected | 35 unique outputs
PASS | Prometheus and Grafana | 8 provisioned panels | 15 queries returned finite values
PASS | Inbox controls | 2 distinct IDs counted | conflicting ID rejected
PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending
PASS | Prometheus export | 6 windows x 3 scrapes | quarantine and timeout isolated
```

## Input and observations

| Offset in `network.readings.v1` | Measurement for `evt-07` | Result |
| --- | --- | --- |
| 0 | 325 ms | GET `/devices/ONT-07` returned 503 and then 200. The enriched event carried `MG`, `NOC-SOUTH` and `DEGRADED`. |
| 1 | 325 ms | No second reading or additional directory call. |
| 2 | 110 ms | The original measurement stayed at 325 ms. The failure topic contained `network.readings.v1:0:2`. |

Before inserting the synthetic backlog, offsets were 3 for input, 1 for enrichment and 1 for failure. The SQL check returned `evt-07|ONT-07|325|NOC-SOUTH|t`. The last field means that the outbox row had a publication timestamp.

## Recovery and observability checks

The [SQL fixture](../fixtures/backlog.sql) inserts 34 additional outbox rows in one transaction. This deliberately bypasses HTTP so the entire backlog is available before the next claim. The first record has an expired lease, while the last belongs to an active attempt.

1. PostgreSQL showed three new confirmation timestamps with **16, 16 and 1** rows. The expired claim advanced to attempt two. The held row remained unpublished on attempt one.
2. The private metrics endpoint reported 34 confirmations across four nonempty claims, including the initial Kafka input. It also reported one pending row, one lookup failure, one replay, zero timestamp conflicts and one quarantine. The check rejected a POST and a different path, and verified that sample IDs and payload values were absent.
3. The script expired the held lease and checked the complete set of **35 distinct IDs** and the final Kafka offset. A single worker ran the scenario. The lease conflict was injected, without a second live process.
4. In monitoring mode the [probe](../scripts/check_metrics.py) logged in through the private Grafana API, verified the provisioned dashboard, checked that Prometheus saw 35 confirmations and zero outstanding rows, and executed all 15 panel expressions.
5. In the default and CI modes, the [recovery probe](../src/test/kotlin/dev/pedro/network/RecoveryProbe.kt) sends one more reading at input offset 3. It verifies the [six checkpoints](recovery.tsv) against the live Kafka group and SQL state. The two new publications raise the enriched log end to 37, with 36 confirmed outbox rows. Two independent control IDs go straight to the example consumer and leave Kafka offsets unchanged.
6. In `Check` mode, a read-only [collector](../scripts/prometheus_windows.py) follows the worker across recovery and two additional scenarios. Twelve conflicting inputs produce twelve more quarantine pointers. The slow device directory then causes three request timeouts and one more pointer. The [six-window capture](telemetry.md) distinguishes current changes from old totals. The previous offset assertions are made before this extra traffic.

In the separate interactive exercise, pressing `b` sent 60 additional readings through Kafka. The database moved from 35 to 95 confirmed events. Closing the prompt removed the temporary dashboard and the Compose project.

The [compatible rollback study](rollout/README.md) includes two original series and a separate rehearsal with coordinated handoffs. One local attempt missed the restoration deadline. A later CI run signaled a pre-existing delay before the injected fault could explain it. Both were rejected. The live CI job runs a fresh series and rechecks all three saved traces.

The **170 tests** include **94 JUnit, 70 Python and 6 Terraform mock tests**. The seven PowerShell safety checks, Prometheus rule tests, live Docker runs, chart and CSV comparisons are tracked separately. Unit tests simulate failed futures, a synchronous send failure, an exhausted budget, a stale marker and a failed confirmation transaction. The separate [worker crash experiment](failover/README.md) stops one publisher between the Kafka acknowledgment and SQL confirmation. It reuses the same packaged service and leaves the lease clock untouched.

The [continuous scenario](continuous/README.md) keeps the input schedule independent of the worker. The [second decision record](adr/0002-continuous-traffic.md) explains how the probe separates the first committed effect of a fresh reading from recovery of the interrupted publication. CI compares a newly calculated summary and SVG with the recorded files and verifies the opposite worker exit separately. A live pair exercises the same invariants without requiring a particular latency.

The Terraform checks cover private networking, zero tasks, non-root execution, secret references, pinned image digests, HTTPS, PostgreSQL certificate verification and subnet count. Broker failover and real AWS permissions remain outside these checks.

[Run the checks](../README.md#2-run-the-worker-locally) · [Como executar](../README.pt-BR.md#2-execute-o-serviço-localmente)
