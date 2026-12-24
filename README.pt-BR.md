# ECS Kafka Enrichment Lab

[English](README.md) · **Português (Brasil)**

[![ECS Kafka CI](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml/badge.svg?branch=main&event=push)](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/workflows/verify.yml)

O que acontece quando a API de inventário falha depois que o consumidor Kafka já salvou uma leitura? Este serviço em **Kotlin e Spring Boot** repete a consulta, preserva a medição original e publica o resultado por meio de uma tabela de saída no PostgreSQL. Java 21 define o contrato do evento. O Terraform descreve a infraestrutura no ECS Fargate.

**Resultado local** · Um broker Kafka real recebeu um evento, uma repetição idêntica e outra com dados conflitantes. A API simulada respondeu 503 e depois 200. O PostgreSQL manteve **uma leitura** e o Kafka recebeu **um evento enriquecido** e uma referência ao conflito.

[Consumidor](src/main/kotlin/dev/pedro/network/ReadingConsumer.kt) · [Publicador](src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) · [Evidências](docs/verification.md) · [Limites de segurança](SECURITY.md)

```mermaid
flowchart LR
    K["network.readings.v1"] --> C["Kotlin · Spring Boot"]
    C -->|1| R["PostgreSQL · leitura"]
    C -->|2| H["API de equipamentos"]
    C -->|3| T["Transação · atualização + outbox"]
    T --> P["Publicador"]
    P --> O["network.enriched.v1"]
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

O [script](scripts/verify.ps1) empacota o JAR, executa **16 testes JUnit** e inicia Kafka, PostgreSQL, um [serviço de inventário simulado](fixtures/directory.py) e a aplicação em uma rede Docker privada. Ele verifica as mensagens e as posições finais dos tópicos, consulta o banco e conta as requisições HTTP. Ao sair, remove os próprios contêineres e volumes.

```text
PASS | API 503 then 200 | 3 Kafka inputs | 1 enriched event | 1 conflict pointer
PASS | PostgreSQL | 1 reading, 1 published outbox row
```

Para compilar o código Java e Kotlin e rodar apenas os testes unitários, execute `mvn -B -ntp -C "-DfailIfNoTests=true" clean verify`. Para testar esse pacote com Docker, use `pwsh -NoProfile -File ./scripts/verify.ps1 -SkipBuild`.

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
2. O serviço insere a leitura se o identificador for novo. Uma repetição já concluída dispensa nova consulta à API. Se o mesmo identificador chegar com outro valor, o serviço preserva a primeira leitura e envia tópico, partição e posição ao tópico de falhas após as retentativas.
3. A consulta HTTP ocorre fora da transação. O serviço atualiza a leitura e grava a [mensagem de saída](src/main/resources/schema.sql) na mesma transação. O publicador reserva a linha, aguarda a confirmação do Kafka e registra a publicação.

**Garantia de entrega.** Se o processo cair depois que o Kafka receber a mensagem e antes que o banco registre a confirmação, a entrega pode se repetir. O consumidor precisa deduplicar pelo `eventId`. O [padrão transactional outbox](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html) grava a alteração e a intenção de publicar na mesma transação.
