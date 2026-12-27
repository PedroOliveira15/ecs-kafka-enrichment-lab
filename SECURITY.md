# Security boundaries

The [local profile](src/main/resources/application-local.properties) uses plaintext Kafka and a fixed HTTP fixture inside an isolated network with no published host ports. The test script generates a temporary database password. The worker runs as a non-root user with a read-only root filesystem.

The [directory client](src/main/kotlin/dev/pedro/network/DeviceDirectory.kt) refuses redirects. It requires an HTTPS origin outside the local fixture, validates device IDs and expects a fixed-length JSON response of up to 4 KiB. The failure topic contains only a replay pointer. Restrict read access to the original topic and retain readings long enough for replay.

[Terraform](infra/worker.tf) is a reviewable configuration with zero tasks. A live environment would require a reviewed AWS account allowlist, private subnets, restricted egress, a digest-pinned ECR image, trusted TLS certificates, Kafka SCRAM credentials, Secrets Manager references and a separately migrated PostgreSQL database. Never commit secrets, state, plans, production readings or logs. Test with mock plans only.

## Monitoring and test data

The local profile enables a read-only `GET /metrics` listener on the private worker network. It exposes bounded labels and aggregates. Prometheus and Grafana run only in the optional monitoring stack. Check mode has no published ports. Explore mode connects only Grafana to a second bridge and publishes its UI on a temporary IPv4 loopback port. The script generates a new admin password and shows it only in interactive mode. Do not share terminal captures with the password. The monitoring services keep their state in memory.

The demo uses Docker on a trusted local machine. Users with access to the Docker engine can inspect container environment variables. The local fixture, plaintext internal traffic and dashboard credentials are unsuitable for shared deployment. For real deployment review access, TLS, retention, network policy and a managed metrics collector first. The saved evidence contains synthetic identifiers and times only.

The [recovery fixture](src/test/resources/recovery.sql) uses database triggers and a short-lived local counter to simulate failures. In this scenario only the test process mounts `target/test-classes`, read-only. The verification script checks the worker JAR for the test classes and SQL fixtures before starting the stack. Run this test only on the disposable Compose stack. The committed trace contains stage names, offsets, flags and counts. The sample inbox retains synthetic JSON for conflict checks. Define retention and data access rules before adapting this design to real traffic.

The [two-worker experiment](docs/failover/README.md) mounts the same read-only test classes into two disposable workers and a probe. The host checks the generated project, service, container name and full ID before sending `SIGKILL` to the worker at the gate. No container has the Docker socket. Only run reviewed code against a trusted local daemon. The report contains synthetic IDs, role names, attempt numbers, offsets, per-ID counts, elapsed times and a workload digest.

The [continuous run](scripts/continuous.ps1) uses the same gate and records the stop request before the process exit. The [host checks](scripts/test-failover-safety.ps1) use a simulated Docker command to exercise remote endpoints, mismatched identities and expired leases. The probe observes offsets and synthetic IDs on the private network. It has no container management permission. Only publish a complete, verified series. Keep candidate files, raw logs and test credentials out of version control.

## Optional metric observation

The [exporter](scripts/prometheus_windows.py) has a fixed query and a single internal HTTP destination. It never forwards labels, credentials, raw messages or arbitrary instructions. Only pass a local triage JAR that you built and reviewed. That optional process runs as the current host user. The verifier removes the two temporary Compose passwords from its environment. Keep local inference on loopback and use synthetic fixtures. Every output is advisory. No model can invoke administrative operations through the lab.

## Local partition exercise

The [observer](src/test/kotlin/dev/pedro/network/PartitionObserver.kt) reads four input offsets and optional assignment state. It has no database password, subscription, host port or Docker socket. Its metrics omit member and device IDs. This is a local test fixture on a disposable broker with no production ACL claim.

The harness passes a strictly bounded numeric window to a separate trusted JAR on stdin. Its environment is limited to runtime paths, locale and the optional local model port. The model receives one fixed symptom. A label, record or exception body never becomes a prompt. The fixture alone controls the fault. No recommendation can operate on the cluster. Use [the read-only checks](docs/operations.md#act-on-a-partition-warning) when a warning fires.

## Contract upgrade and rollback

[The exercise](scripts/rollout.ps1) compiles its reference reader from one fixed Git commit. Use a trusted full clone and a local Docker engine. The controller runs in a non-root, read-only container. It starts and stops only its own child JVMs. The original JAR and the separate test JAR mount read-only. The temporary signal files live in the container's private tmpfs. The test-only delay and the controller are excluded from the [release package](scripts/worker-package.ps1). No Docker socket, host PID namespace, cloud account or public port is needed.

Keep the original topic restricted. A timestamp is untrusted input and cannot authorize a change or determine delivery order. The conflict metric has no event labels. Public traces allow only numeric timings, offsets, synthetic references and verification fields. Check the [evidence](scripts/check_rollout.py) before sharing. Never publish intermediate logs, credentials or captured traffic from real devices.

## Segurança

O perfil local usa uma rede Docker interna, sem portas publicadas. A senha do banco é temporária. HTTP e Kafka sem TLS ficam restritos à demonstração. Fora desse ambiente, a API exige HTTPS e respostas JSON com tamanho declarado de até 4 KiB. O cliente recusa redirecionamentos. O tópico de falha guarda apenas a referência para reprocessamento.

Um ambiente real exige revisão da conta, rede privada com saída restrita, certificados confiáveis, Kafka com SCRAM, segredos gerenciados, imagem fixa por digest e banco com migrações aplicadas. Mantenha credenciais, estado do Terraform, planos, dados reais e logs fora do Git. Para testar, execute apenas os planos simulados.

O perfil local habilita somente `GET /metrics` na rede privada do serviço. O modo `Check` não publica portas. No modo `Explore`, apenas o Grafana recebe uma segunda rede e uma porta temporária em `127.0.0.1`. O script gera uma senha de administrador por execução. Evite compartilhar a tela com essa senha. Quem controla o Docker pode consultar as variáveis dos contêineres. Use apenas uma máquina local de confiança e dados sintéticos.

O [teste de recuperação](docs/recovery.pt-BR.md) usa gatilhos SQL apenas no PostgreSQL descartável do Compose. Nesse cenário, só o processo de teste monta `target/test-classes` para leitura. O script verifica se o JAR do worker exclui as classes de teste e os arquivos SQL da demonstração antes de iniciar os contêineres. A tabela de recebimentos guarda o JSON sintético para identificar conflitos. A evidência pública usa somente nomes de etapas, offsets, indicadores e contagens.

O [teste com duas réplicas](docs/failover/README.md) monta as classes de teste para leitura em dois workers descartáveis e em um observador. Antes de enviar `SIGKILL`, o script confere o projeto, o serviço, o nome e o ID completo do contêiner que chegou à barreira. Nenhum contêiner recebe acesso ao socket do Docker. Use apenas código revisado e um Docker local de confiança. A evidência contém IDs sintéticos, nomes de réplicas, tentativas, offsets, contagens por ID, tempos e o resumo SHA-256 da carga.

O exportador consulta o Prometheus na rede privada e descarta rótulos, identificadores e conteúdo de mensagens. O JAR opcional roda com a sua conta local. Use apenas o artefato que você compilou e revisou. O script retira as senhas temporárias do ambiente do JAR. As sugestões precisam de revisão humana e não executam ações.

O [ensaio com tráfego contínuo](scripts/continuous.ps1) usa a mesma barreira. O host registra a solicitação de parada e confere o horário de saída. Os [testes do host](scripts/test-failover-safety.ps1) simulam o Docker e rejeitam conexões remotas, identidade incorreta e reservas vencidas. A sonda observa offsets e IDs sintéticos dentro da rede privada. Publique apenas séries completas e validadas. Deixe arquivos intermediários, logs e credenciais fora do Git.


No [ensaio por partição](docs/partitions/README.pt-BR.md), o observador consulta quatro posições no Kafka e, quando disponível, a atribuição das partições. Fica em uma rede local de teste sem porta publicada, senha de banco ou acesso ao Docker. A JVM de triagem recebe uma janela numérica limitada e um ambiente restrito. O modelo recebe só uma frase fixa. Nenhuma sugestão tem permissão para atuar no cluster.

O [ensaio de reversão](docs/rollout/README.pt-BR.md) exige um clone completo e confiável. O controlador roda em uma rede privada, sem porta publicada nem acesso ao socket do Docker. Ele encerra apenas os processos que criou no contêiner. O atraso artificial fica fora do JAR publicado. Use apenas dados sintéticos e preserve as posições de leitura e os recibos durante a reversão.
