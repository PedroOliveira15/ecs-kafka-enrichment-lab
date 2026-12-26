# Como detectar uma partição parada com tráfego contínuo

[English](README.md) · [Worker](../../README.pt-BR.md) · [Triagem com Spring AI](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/docs/partitions/README.pt-BR.md) · [Execução local](#gere-novos-dados)

**Como descobrir quais partições pararam enquanto a fila ainda recebe mensagens?** No [ensaio anterior](../continuous/README.pt-BR.md), as leituras das partições transferidas demoraram mais para produzir efeito, embora todas as execuções terminassem com a fila vazia. Desta vez, medimos quando uma pessoa poderia identificar o problema.

![Atraso observado e disparo dos alertas em cada queda](detection.svg)

## Resultados da primeira série completa

Duas réplicas dividiram quatro partições em um único broker Kafka local. Cada cenário usou rede e banco novos. Antes de cada interrupção, executamos um controle saudável. O quinto cenário atrasou uma leitura na P0. No total, o verificador conferiu 95 coletas originais e 465 avaliações da regra. Também verificou as consultas dos nove painéis do Grafana em cada execução.

| Cenário | Partições em alerta | Primeiro alerta conjunto após a saída | Fim do alerta após a saída | Pico observado de atraso em registros, P0 a P3 | Spring AI ao vivo |
| --- | --- | ---: | ---: | --- | --- |
| Controle A | Nenhuma | — | — | 1, 1, 1, 1 | — |
| Queda de A | P0 e P1 | **10,367 s** | 50,367 s | 99, 99, 0, 0 | [Acúmulo na fila · 6,045 s](live-1-qwen3.json) |
| Controle B | Nenhuma | — | — | 0, 0, 0, 0 | — |
| Queda de B | P2 e P3 | **14,927 s** | 49,927 s | 0, 0, 98, 98 | [Acúmulo na fila · 7,306 s](live-2-qwen3.json) |
| Pausa de 3,001 s | Nenhuma | — | — | 5, 5, 0, 0 | — |

Os dois alertas respeitaram a **meta local de 20 segundos**. O Prometheus identificou as duas partições antes de a sonda registrar a nova atribuição estável. Durante a inicialização dos grupos, houve um aviso independente de dados indisponíveis em **8 avaliações** no total. Nenhuma partição que permaneceu com a réplica saudável gerou alerta de parada.

**Como ler os tempos.** As duas colunas centrais partem da saída que o Docker registrou. A primeira termina na avaliação que sinalizou as duas partições. A seguinte termina na primeira avaliação válida sem alerta após o último disparo. A sonda também registra quando soube da saída usando um relógio monotônico separado. A coluna final mede a avaliação no Java, incluindo o Qwen3 local via Spring AI, sem o tempo de inicialização da JVM. O prazo de 20 segundos exclui inferência, transporte da notificação e resposta humana. O alerta pode cessar antes de o atraso zerar. O verificador confere a drenagem separadamente.

**Em cada execução**, após o aquecimento, enviamos uma leitura isolada, 720 leituras novas ao longo de 90 segundos e 72 reenvios idênticos. A falha interrompeu o publicador após o Kafka aceitar a leitura isolada e antes da confirmação no banco. Os controles e a pausa produziram 721 saídas cada. Cada queda produziu **722 saídas e 721 efeitos confirmados**. Um recibo na mesma transação do incremento impediu a contagem dupla. As cinco execuções chegaram aos offsets `[200,199,199,199]` sem atraso final, pendências na outbox ou mensagens na fila de falhas. A garantia vale para o efeito local no PostgreSQL. Os dados são sintéticos e não medem a capacidade da AWS.

[Resumo](summary.json) · [Observações e carga](results.json) · [Sete janelas](windows.json) · [Decisão de arquitetura em inglês](../adr/0003-partition-progress.md)

## Repetição com verificações adicionais

Na [segunda série](repeat/summary.json), a regra voltou a conferir diretamente o intervalo mais antigo, o coletor esperou as posições finais exatas da sonda e a JVM de triagem recebeu apenas as variáveis de ambiente necessárias. Mantivemos a carga, o intervalo, o limite de atraso e a meta de detecção. O mesmo verificador confere os dois conjuntos de dados.

| Queda | Partições | Alerta conjunto | Fim do alerta | Avaliação em Java |
| --- | --- | ---: | ---: | ---: |
| A | P0 e P1 | 11,739 s | 51,739 s | [4,833 s](repeat/live-1-qwen3.json) |
| B | P2 e P3 | 15,043 s | 50,043 s | [4,740 s](repeat/live-2-qwen3.json) |

Nas duas séries, as **quatro quedas medidas** respeitaram a meta de 20 segundos. Os quatro controles saudáveis e as duas pausas curtas passaram sem alerta de parada. As dez execuções terminaram com 721 efeitos e atraso zero. A faixa de tempos descreve este pequeno ensaio local. [Dados da repetição](repeat/results.json) · [Janelas de reprodução](repeat/windows.json)

## Como o detector funciona

1. O [observador](../../src/test/kotlin/dev/pedro/network/PartitionObserver.kt) usa o Kafka Admin sem entrar no grupo de consumo. Lê primeiro a posição confirmada e depois o fim do log em cada partição. Como as leituras são sequenciais, o atraso pode parecer maior por um instante. A atribuição é um dado auxiliar. Um processo que morreu pode continuar listado no grupo.
2. As [regras](../../monitoring/partitions/rules.yml) exigem três coletas completas nas quatro partições, com intervalo de 4 a 6 segundos. O fim do log precisa avançar nos dois intervalos. A posição confirmada deve permanecer igual e o atraso final deve chegar a pelo menos dez registros. Ausência de dados, regressão ou inconsistência invalidam a janela. O [painel](../../monitoring/partitions/dashboard.json) diferencia dados desconhecidos de atraso zero.
3. O [coletor](../../scripts/partition_scrapes.py) busca as coletas originais e as avaliações de alerta no Prometheus. Em cada queda, solicita uma decisão ao vivo quando a janela atual e as partições do alerta coincidem. A entrada contém apenas horários, estado das coletas e vetores de posições. A identificação da réplica interrompida, os alertas e as mensagens do Kafka ficam fora da entrada.
4. A [política Java](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/src/main/java/dev/pedro/triage/PartitionTriage.java) recalcula as partições e reavalia o horário após a inferência. Só uma frase fixa chega ao modelo. `QUEUE_BACKLOG` indica um roteiro de verificação para uma pessoa. Em caso de dúvida ou expiração, a decisão é `REVIEW`. O modelo não altera o Kafka nem os processos.
5. O [verificador](../../scripts/check_partitions.py) compara a carga enviada, a atribuição anterior à falha e os instantes das avaliações. Rejeita alertas adiantados, tardios, dados incompletos ou posições finais incorretas. A tolerância para a avaliação refletir uma coleta é de até 4 s. O [gráfico](../../scripts/plot_partitions.py) usa apenas os dados verificados.

Na [primeira janela ao vivo](live-1.json), o fim da P0 avançou de 4 para 15 e depois 26, enquanto a posição confirmada permaneceu em 4. Na P2, o fim e a posição confirmada avançaram juntos de 3 para 14 e 25. Por isso, o alerta incluiu P0 e P1 e deixou P2 e P3 de fora.

## Confira as medições sem serviços externos

Instale Git e Python 3.10+. No Windows, troque `python3` por `python` se necessário. Os scripts usam a biblioteca padrão.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
python3 -B -m unittest discover -s scripts -p "test_*.py"
python3 -B scripts/check_partitions.py docs/partitions/results.json --live qwen3
python3 -B scripts/check_partitions.py docs/partitions/repeat/results.json --live qwen3
python3 -B scripts/plot_partitions.py --check
```

Espere 52 testes aprovados, cinco linhas `PASS` em cada série e a confirmação do gráfico. Nesse comando, `--live qwen3` **confere os arquivos de entrada e saída gravados ao vivo**, seus resumos SHA-256 e a linha do tempo, sem chamar o modelo.

## Gere novos dados

Instale JDK 21, Maven 3.9+, PowerShell 7.4+ e Docker com contêineres Linux e Compose v2. Inicie o Docker local e escolha um dos comandos na pasta que contém `pom.xml`. Na primeira execução a máquina precisa baixar bibliotecas e imagens.

```sh
# Um controle, uma queda de A e uma pausa curta
pwsh -NoProfile -File ./scripts/partitions.ps1 -Worker worker-a

# Série completa com as duas quedas e a pausa
pwsh -NoProfile -File ./scripts/partitions.ps1
```

O script executa os testes da JVM e o `promtool`, prepara os serviços e interrompe somente a réplica descartável identificada na barreira após a confirmação do Kafka. Cada cenário leva pelo menos 90 segundos, além da inicialização e da limpeza. Use `-Python python3.12` para selecionar o interpretador. Use `-SkipBuild` apenas após uma compilação válida. `-SkipPause` pula a pausa. Ao concluir, procure `Verified partition evidence` e o caminho de `target/partitions-<id>`. Uma série incompleta não recebe `results.json` nessa pasta. Os recursos temporários do Compose são removidos ao final.

### Inclua a triagem ao vivo

Na raiz do worker, clone o projeto complementar em uma pasta irmã livre ou use uma compilação local revisada. O JAR roda com a sua conta. Estes comandos usam regras locais por padrão.

```sh
git clone https://github.com/PedroOliveira15/incident-triage-evals-lab.git ../incident-triage-evals-lab
mvn -f ../incident-triage-evals-lab/pom.xml -B -ntp -C "-DfailIfNoTests=true" clean verify
pwsh -NoProfile -File ./scripts/partitions.ps1 -TriageJar ../incident-triage-evals-lab/target/triage-lab.jar
```

Para usar o modelo local, inicie o Ollama, execute `ollama pull qwen3:4b-instruct` e acrescente `-TriageEngine qwen3` ao último comando. Aqueça o modelo antes com a [reprodução das sete janelas](https://github.com/PedroOliveira15/incident-triage-evals-lab/blob/main/docs/partitions/README.pt-BR.md). Defina `TRIAGE_OLLAMA_PORT` apenas se usar outra porta local. A janela expira se a última amostra tiver mais de dez segundos. Falha do provedor reprova a verificação sem troca silenciosa de mecanismo. A pasta também guarda `live-1.json`, `live-2.json` e as decisões. O exercício dispensa conta AWS e chave paga.

## Limites

Um lote demorado pode disparar a regra. Um consumidor lento que continua confirmando posições pode passar despercebido. Uma partição ociosa não fornece evidência de parada. São poucas execuções correlacionadas em um único broker. Para outra carga, valide a frequência de confirmação e os limites. Consulte o [guia operacional](../operations.md#act-on-a-partition-warning) antes de interpretar um alerta.
