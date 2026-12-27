# ECS Kafka Enrichment Lab

[English](README.md) · **Português (Brasil)**

[![ECS Kafka CI](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml/badge.svg?branch=main&event=push)](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml)

Este serviço em **Kotlin e Spring Boot** recebe leituras de telecom pelo Kafka, consulta um inventário por HTTP e grava o resultado no PostgreSQL. O publicador lê a tabela de saída (outbox) e envia os dados enriquecidos ao Kafka. Java 21 define o contrato. O Terraform descreve o destino no ECS Fargate.

**Como reverter uma versão depois de alterar o evento Kafka?** O JAR antigo rejeita o horário opcional da leitura. No primeiro ensaio local, 37 de 480 leituras demoraram mais de cinco segundos com a falha induzida. A reversão para o leitor compatível preservou **um efeito para cada um dos 480 IDs**. Nenhuma leitura ultrapassou o limite nos dois controles. [Veja a linha do tempo](docs/rollout/README.pt-BR.md) · [Execute o ensaio](#teste-a-reversão-sob-carga) · [Leia a decisão em inglês](docs/adr/0004-compatible-rollout.md).

**Quais partições pararam de avançar?** Em quatro quedas locais, o Prometheus identificou apenas as duas partições afetadas em **10,367 a 15,043 s**. Os quatro controles saudáveis e as duas pausas de três segundos passaram sem alerta de partição parada. O Spring AI sugeriu verificar o acúmulo na fila em cada incidente. As dez execuções terminaram com atraso zero e 721 efeitos únicos. [Consulte as evidências](docs/partitions/README.pt-BR.md) · [Reproduza o ensaio](#detecte-uma-partição-parada) · [Leia a decisão técnica](docs/adr/0003-partition-progress.md).

**Tráfego contínuo durante a queda** · A fila terminou vazia nas seis execuções locais. Para as leituras novas nas partições transferidas, a mediana dos p95 até o primeiro efeito confirmado foi de **45,062 s** durante a recuperação e **0,413 s** para os mesmos IDs nos controles. Cada queda gerou 722 saídas e 721 incrementos. [Veja o gráfico e os dados](docs/continuous/README.pt-BR.md) · [Execute um par](#mantenha-o-tráfego-durante-a-recuperação).

**Desempenho local em rajadas** · A mediana dos p95 caiu de **28,941 s para 884 ms**. O número de consultas de reserva com a fila vazia caiu de **120 para 60 por minuto**. A versão com intervalo fixo de 50 ms fez 1.177. Cada versão produziu **180 saídas únicas para 198 entradas**. Cada lote de teste tinha 60 IDs novos e seis repetições idênticas.

**Recuperação após o aceite do Kafka** · O PostgreSQL desfez a primeira confirmação de publicação. Na nova tentativa, uma leitura apareceu nos offsets **35 e 36**. O consumidor registrou **um único incremento**, mesmo ao reler o primeiro offset. [Veja as seis etapas e os dados do teste](docs/recovery.pt-BR.md).

**Duas réplicas, quatro partições de entrada** · Após a interrupção de um processo, a réplica restante processou novas leituras nas partições que assumiu. Cada uma das três execuções locais com falha gerou **1.001 registros de saída e 1.000 efeitos confirmados**. Cada controle gerou 1.000 de ambos. [Consulte as medições](docs/failover/README.md) e [a decisão de arquitetura](docs/adr/0001-worker-failover.md) em inglês.

**Triagem com Spring AI** · O Prometheus distingue uma leitura em quarentena de um timeout no inventário. O [laboratório de triagem](https://github.com/PedroOliveira15/incident-triage-evals-lab) avalia os dados com regras locais ou com Qwen3 no Ollama. A falha de confirmação no PostgreSQL e sinais conflitantes seguem para revisão humana sem chamar o modelo. [Veja como reproduzir](docs/telemetry.md#guia-em-português).

[Medição e dados brutos](docs/benchmark.md) · [Guia operacional](docs/operations.md) · [Evidências da integração](docs/verification.md) · [Limites de segurança](SECURITY.md)

O [publicador](src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) reserva até **16 linhas** de uma vez. Após um lote bem-sucedido, espera 5 ms. Com a fila vazia, aumenta a espera até 1 s. Depois de uma pausa, a primeira leitura pode esperar pela próxima consulta e ainda precisa ser publicada e confirmada. Há [testes separados](docs/verification.md) para falha HTTP e reenvio com dados conflitantes.

```mermaid
flowchart LR
    K["network.readings.v1"] --> C["Kotlin · Spring Boot"]
    C -->|1| R["PostgreSQL · leitura"]
    C -->|2| H["API de equipamentos"]
    C -->|3| T["Transação · atualização + outbox"]
    T --> P["Publicador · até 16 por lote"]
    P --> O["network.enriched.v1"]
    O -.-> I["Consumidor de teste · recibo + contador"]
    P -.->|Micrometer| M["Prometheus"]
    K -.-> B["Leitura de offsets · duas réplicas"]
    B -.-> M
    M -.-> G["Grafana"]
    M -.-> W["3 coletas · contadores ou offsets"]
    W -.-> A["Regras ou Spring AI local"]
    A -.-> D["Revisão humana"]
    C -->|Falha persistente| F["network.failed.v1"]
```

## 1. Baixe o projeto

[Baixe o ZIP](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/archive/refs/heads/main.zip), extraia o conteúdo e abra um terminal em `ecs-kafka-enrichment-lab-main`. Para usar Git, execute estes comandos.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
```

## 2. Execute o serviço localmente

Instale **JDK 21**, **Maven 3.9+**, **PowerShell 7.4+** e **Docker com contêineres Linux e Compose v2+**. Abra o terminal na pasta de `pom.xml`. Confira se o Maven usa o JDK 21. A primeira execução baixa bibliotecas e imagens. Não é necessário ter conta AWS nem chave de API.

```sh
java -version
mvn -version
docker compose version
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1
```

O [script](scripts/verify.ps1) empacota o JAR, executa **94 testes JUnit** e inicia Kafka, PostgreSQL, um [serviço de inventário simulado](fixtures/directory.py) e a aplicação em uma rede Docker privada. Ele verifica os tópicos, as consultas HTTP e a validade das reservas. O primeiro caso gera uma saída. Uma segunda carga de 34 registros adicionados por SQL testa a publicação em lotes. Por fim, o teste de recuperação força duas falhas no banco, reabre o consumidor e compara o arquivo `target/recovery.tsv` com [a evidência publicada](docs/recovery.tsv). O script remove os contêineres e volumes que criou.

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
PASS | Metrics | 4 nonempty claims | 1 active lease | bounded labels and GET only
PASS | Backlog | 16 + 16 + 1 rows | expired lease reclaimed | active lease respected | 35 unique outputs
PASS | Inbox controls | 2 distinct IDs counted | conflicting ID rejected
PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending
```

Para compilar o código Java e Kotlin e rodar apenas os testes unitários, execute `mvn -B -ntp -C "-DfailIfNoTests=true" clean verify`. Para testar esse pacote com Docker, use `pwsh -NoProfile -File ./scripts/verify.ps1 -SkipBuild`.

### Teste a reversão sob carga

Com **Python 3.10+** e o ZIP ou o clone, confira a evidência na raiz do projeto com o primeiro comando. Use `python` no Windows se não houver `python3`. Para executar o segundo comando, use um **clone completo do Git**. O script compila a versão anterior a partir do histórico.

```sh
python3 -B scripts/check_rollout.py docs/rollout/results.json
pwsh -NoProfile -NonInteractive -File ./scripts/rollout.ps1
```

Espere `A | original accepted | extended rejected` e, em seguida, a aceitação dos dois formatos por B. Cada rodada deve mostrar `480 effects`. Só a réplica com atraso induzido deve acionar a reversão. Numa parada planejada, a réplica em teste deixa de reservar linhas e conclui as próprias publicações. A réplica com falha ainda sofre encerramento forçado. O ensaio [verifica qual confirmação disparou o alerta](docs/rollout/README.pt-BR.md#como-descartamos-um-atraso-anterior), a migração, a mensagem retida, os horários, os reenvios e as referências de falha antes de gravar `target/rollout.json`. [Veja o passo a passo e os resultados](docs/rollout/README.pt-BR.md).

### Teste a queda de uma réplica

Instale também o **Python 3.10 ou superior**. Na raiz do projeto, confira a evidência salva sem precisar do Docker e depois execute um controle e uma queda. No Windows, use `python` se o comando `python3` estiver indisponível. Para escolher outro interpretador, acrescente `-Python caminho/do/python` ao comando do PowerShell.

```sh
python3 -B scripts/check_failover.py docs/failover/results.json
pwsh -NoProfile -NonInteractive -File ./scripts/failover.ps1 -Pairs 1
```

Espere a mensagem `PASS | Failover | 1 matched pair`, atraso zero nas quatro partições e um único efeito por ID. O script interrompe somente o worker descartável que chegou à barreira após o aceite do Kafka. Omita `-Pairs 1` para repetir os [três pares do estudo](docs/failover/README.md). Cada execução usa uma rede privada nova. Os pares concluídos ficam em `target/failover.json`. O arquivo publicado permanece intacto.

### Mantenha o tráfego durante a recuperação

Use os pré-requisitos acima e **Python 3.10+**. Na pasta que contém o `pom.xml`, confira os três pares arquivados e o gráfico. Esta etapa usa apenas Python e funciona sem internet. No Windows, substitua `python3` por `python` ou pelo caminho do executável.

```sh
python3 -B scripts/check_continuous.py docs/continuous/results.json
python3 -B scripts/plot_continuous.py docs/continuous/results.json --check docs/continuous/traffic.svg
```

Para executar um novo controle e uma queda, inicie o Docker. Cada rodada envia uma leitura isolada antes do fluxo, 720 leituras novas em 90 segundos e 72 reenvios idênticos. Reserve alguns minutos adicionais para a compilação, o aquecimento e a limpeza. Use `-Python /caminho/do/python` se necessário.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/continuous.ps1 -Pairs 1
python3 -B scripts/check_continuous.py target/continuous.json --pairs 1 --summary target/summary.json
python3 -B scripts/plot_continuous.py target/continuous.json --pairs 1 --output target/traffic.svg
```

Espere `PASS | Continuous traffic | 1 matched pair`, 721 incrementos por execução e atraso final zero nas quatro partições. O script valida o controle antes de interromper uma réplica verificada no cenário de falha. Somente séries completas recebem o nome de arquivo final. Abra `target/traffic.svg` no navegador. Para reproduzir os três pares, omita `-Pairs 1` e as duas ocorrências de `--pairs 1`. [Consulte os resultados e os critérios de cobertura](docs/continuous/README.pt-BR.md).

### Detecte uma partição parada

Use Python 3.10+ para conferir as cinco execuções e o [gráfico](docs/partitions/detection.svg) sem internet. No Windows, troque `python3` por `python` se necessário. O primeiro comando valida os relatórios salvos sem carregar o modelo.

```sh
python3 -B scripts/check_partitions.py docs/partitions/results.json --live qwen3
python3 -B scripts/plot_partitions.py --check
```

Para gerar um controle, uma queda e uma pausa curta, inicie o Docker local e use as ferramentas de compilação indicadas acima.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/partitions.ps1 -Worker worker-a
```

Espere três resultados `PASS` com 721 efeitos cada e um novo arquivo `target/partitions-*/results.json`. Remova `-Worker worker-a` para testar as duas réplicas. O [passo a passo](docs/partitions/README.pt-BR.md) explica o prazo de 20 segundos e como usar a triagem local com um JAR separado.

### Observe uma leitura com o Spring AI

Com os dois repositórios em pastas vizinhas, compile o JAR de triagem e rode a integração na raiz deste projeto. A execução padrão usa regras locais. O [guia em português](docs/telemetry.md#guia-em-português) também mostra como usar o Qwen3, inspecionar as seis janelas do Prometheus e consultar o painel interativamente.

```sh
git clone https://github.com/PedroOliveira15/incident-triage-evals-lab.git ../incident-triage-evals-lab
mvn -f ../incident-triage-evals-lab/pom.xml -B -ntp -C "-DfailIfNoTests=true" clean verify
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar
```

Se já tiver o segundo projeto, pule o comando de clone. Espere `Observation | rules-v1 | QUARANTINE | DEAD_LETTER | human review required`.

### Explore o painel

```sh
pwsh -NoProfile -File ./scripts/verify.ps1 -Monitoring Explore
```

Abra a URL temporária do Grafana exibida no terminal. Entre como `lab` com a senha gerada para a execução. Digite `b` no terminal para produzir mais 60 leituras. Pressione Enter sem digitar nada para encerrar e remover o ambiente. Só o Grafana abre uma porta aleatória em `127.0.0.1`. Para verificar os oito painéis e as 15 consultas sem interação, use `-Monitoring Check`, como no CI. O modo interativo `Explore` preserva o estado inicial do painel e pula as falhas da etapa final.

### Confira os resultados de desempenho

```sh
pwsh -NoProfile -File ./scripts/compare.ps1
```

O comando confere as 540 linhas medidas e os resumos sem iniciar o Docker. Para gerar dados novos, use um clone Git completo e execute os três comandos do [roteiro de medição](docs/benchmark.md#reproduce-the-experiment). Os tempos variam conforme a máquina. O CI verifica os cálculos publicados e o comportamento do serviço sem impor um tempo fixo ao executor.

## 3. Verifique a infraestrutura

Instale o [Terraform](https://developer.hashicorp.com/terraform/install) 1.9 ou posterior da série 1.x. O CI usa 1.17.3. Execute estes comandos na raiz do projeto. A inicialização baixa o provedor fixado no [arquivo de dependências](infra/.terraform.lock.hcl).

```sh
terraform -chdir=infra fmt -check -recursive
terraform -chdir=infra init -backend=false -input=false -lockfile=readonly
terraform -chdir=infra validate
terraform -chdir=infra test -no-color
```

Os [testes](infra/tests/safety.tftest.hcl) usam [um provedor AWS simulado](https://developer.hashicorp.com/terraform/language/tests/mocking) e executam apenas `plan`. Nenhuma credencial é necessária. O [CI](.github/workflows/verify.yml) tem permissão de leitura e roda em pushes e pull requests para `main` ou por acionamento manual. Não execute `terraform apply` para testar este projeto. A criação de recursos reais pode gerar custos.

O resultado esperado é **6 passed, 0 failed**. O [serviço Fargate](infra/worker.tf) inicia com zero tarefas. A função de execução consulta Secrets Manager, ECR e CloudWatch. A aplicação não recebe permissões para APIs da AWS. O teste não inclui implantação na nuvem.

## 4. Acompanhe uma leitura

```json
{"eventId":"evt-07","deviceId":"ont-07","latencyMs":325}
```

1. O [contrato em Java](src/main/java/dev/pedro/network/Reading.java) valida os dados, normaliza o equipamento para `ONT-07` e mantém a chave `evt-07`. A regra fictícia classifica latências a partir de 250 ms como `DEGRADED`.
2. O serviço insere a leitura se o identificador for novo. Uma repetição já concluída dispensa nova consulta à API. Se o mesmo identificador chegar com outro equipamento ou outra latência, o serviço preserva a primeira leitura e envia tópico, partição e posição ao tópico de falhas após as retentativas.
   O campo opcional `observedAt` registra a hora da medição em UTC. O reenvio preserva o primeiro valor, inclusive quando a hora é desconhecida. Uma hora informada diferente incrementa um contador de conflitos. O evento de saída mantém os seis campos originais.
3. A consulta HTTP ocorre fora da transação. O serviço atualiza a leitura e grava a [mensagem de saída](src/main/resources/schema.sql) na mesma transação. O publicador reserva um lote e registra apenas os envios que o Kafka confirmou enquanto a reserva daquela tentativa continua válida.

**Garantia de entrega.** Se o processo cair depois que o Kafka receber a mensagem e antes que o banco registre a confirmação, a entrega pode se repetir. O [consumidor de exemplo](src/test/kotlin/dev/pedro/network/ReadingInbox.kt) grava o `eventId` e o incremento na mesma transação antes de confirmar o offset. A proteção vale para este efeito no PostgreSQL. O [padrão transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) grava a alteração e a intenção de publicar na mesma transação.
