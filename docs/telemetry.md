# From Prometheus to Spring AI

[English setup](../README.md#2-run-the-worker-locally) · [Guia em português](#guia-em-português) · [Case study](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/docs/telemetry/README.md) · [Measured decisions](https://github.com/PedroOliveira15/incident-triage-evals-lab/tree/main/docs/telemetry)

This guide covers the v1 worker counters. For input offsets from an independent Kafka observer, use the [v2 partition study](partitions/README.md).

**One worker, two separate processes.** Kafka processing never waits for an AI response. A Python collector on the private Compose network reads Prometheus. PowerShell passes three aligned scrapes to a second, local Java process. The first check is deterministic. Only a recent, isolated increase in quarantined readings or directory timeouts can reach Spring AI. A human decides what to do.

## Run both projects

Use Git, JDK 21, Maven 3.9+, PowerShell 7.4+ and Docker with Linux containers. From the directory where you keep your projects, run the commands below. Skip either clone if it already exists. Review the JAR source before running local code.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
git clone https://github.com/PedroOliveira15/incident-triage-evals-lab.git
cd incident-triage-evals-lab
mvn -B -ntp -C "-DfailIfNoTests=true" clean verify
cd ../ecs-kafka-enrichment-lab
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar
cd ../incident-triage-evals-lab
pwsh -NoProfile -NonInteractive -File ./scripts/verify-metrics.ps1 -Capture ../ecs-kafka-enrichment-lab/target/triage-windows.json
```

Expect an observation with `QUARANTINE | DEAD_LETTER` while the worker is running. The last command verifies a replay of all six saved windows. It reports two routed decisions and four deferrals. Without `-TriageJar`, `Check` still creates `target/triage-windows.json` for offline use.

To use Spring AI, install Ollama, start its local service and run `ollama pull qwen3:4b-instruct` once. The download is about 2.5 GB. From the **worker** repository run the following commands. Ollama defaults to `127.0.0.1:11434`. Use `TRIAGE_OLLAMA_PORT` only for another local port.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar -TriageEngine qwen3
cd ../incident-triage-evals-lab
pwsh -NoProfile -NonInteractive -File ./scripts/verify-metrics.ps1 -Engine qwen3 -Capture ../ecs-kafka-enrichment-lab/target/triage-windows.json
```

The worker verifier saves `target/observation-qwen3.json`. The triage project saves `target/metrics-qwen3.json` for the replay. An unavailable model fails the check. The two applications do not share a database or cloud credentials.

## Read the signals

The [collector](../scripts/prometheus_windows.py) requests one fixed 22-second range from Prometheus and takes the latest three actual scrapes, spaced four to six seconds apart. It discards labels. It requires exactly one series per field, matching timestamps, healthy scrape and snapshot flags, a last point at most ten seconds old, plausible gauges and consistent counter deltas. An incomplete observation cannot trigger a model call.

| Step | What the lab produces | What the triage process should do |
| --- | --- | --- |
| 1 | Stable counters after the initial retry and conflict | Defer |
| 2 | A failed publication marker after Kafka acknowledged the reading | Defer, even when the outbox drains before the next scrape |
| 3 | Twelve conflicting readings start reaching quarantine | Suggest `DEAD_LETTER` for fresh increases |
| 4 | The quarantine total remains at 13 without increasing | Defer |
| 5 | The synthetic directory exceeds the three-second client deadline | Suggest `UPSTREAM_TIMEOUT` while the signal is isolated |
| 6 | Timeouts and a quarantine increase overlap after retry exhaustion | Defer. Both signals can come from the same reading |

The [monitoring check](../scripts/triage-export.ps1) selects these checkpoints on purpose. The [recovery trace](recovery.md) completes before the additional input traffic. Observations retain only times, flags and counters or gauges. The directory timeout count is a subset of all directory failures. An HTTP 503 alone does not establish a timeout. Outbox depth measures work awaiting publication, while consumer lag needs a separate measurement.

## Interactive observation

From the worker repository, run `pwsh -NoProfile -File ./scripts/verify.ps1 -Monitoring Explore -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar`. Type `m` to read the most recent window without selecting a scenario. The verifier accepts `-TriageEngine qwen3` here too. A quiet window normally returns `REVIEW` without a model request. Type `b` for a burst or press Enter to remove the lab. The only published port is the temporary Grafana loopback port. No AWS deployment, model subscription or external API is required.

## Guia em português

Este guia descreve os contadores do worker na versão 1. A [versão 2](partitions/README.pt-BR.md) observa as partições de entrada diretamente no Kafka.

Instale Git, JDK 21, Maven 3.9+, PowerShell 7.4+ e Docker com contêineres Linux. Execute [o primeiro bloco de comandos](#run-both-projects) a partir da pasta onde guarda seus projetos. Pule os clones existentes. A execução com regras locais gera uma decisão ao vivo para a quarentena e confere as seis janelas do Prometheus. Procure `6 windows | 2 engine calls | 4 guarded`. A confirmação que falhou depois do aceite do Kafka exige revisão. O contador identifica a falha da chamada e não determina sozinho o resultado da transação.

Para usar o Spring AI, inicie o Ollama local, execute `ollama pull qwen3:4b-instruct` e use o segundo bloco na raiz do projeto ECS. O relatório ao vivo fica em `target/observation-qwen3.json` no ECS. A reprodução fica em `target/metrics-qwen3.json` no projeto de triagem. No [modo interativo](#interactive-observation), digite `m` para consultar a janela atual, `b` para enviar uma rajada e Enter para encerrar. Nenhuma decisão executa correções. [Resultados e limites em português](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/docs/telemetry/README.pt-BR.md).
