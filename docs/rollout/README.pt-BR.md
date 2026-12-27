# Como reverter uma atualização do Kafka com dois formatos de evento em trânsito

[English](README.md) · **Português (Brasil)** · [Projeto](../../README.pt-BR.md) · [Plano do ensaio](rfc.md) · [Decisão de arquitetura](../adr/0004-compatible-rollout.md)

**Decisão técnica** · Manter disponível uma versão capaz de ler os dois formatos. Um equipamento pode indicar latência baixa mesmo quando a medição é antiga. O campo `observedAt` preserva o instante em que o equipamento fez a leitura. O JAR original rejeita essa quarta chave. Mesmo quando o produtor deixa de enviá-la, algumas mensagens já estão no Kafka e precisam ser processadas.

## O que aconteceu sob carga

O produtor enviou os mesmos 480 IDs em quatro partições durante 60 segundos por cenário. O controle estável e as duas reinicializações planejadas ficaram dentro do limite de cinco segundos. Com o atraso induzido na segunda réplica, **37 leituras ultrapassaram o limite**, todas nas partições dessa réplica. Após a substituição pela versão compatível, cada ID tinha um único efeito no banco.

![Os controles ficaram abaixo de 1,5 segundo. A falha criou uma fila em P2 e P3 enquanto P0 e P1 continuaram avançando. A fila foi processada antes de a segunda réplica voltar.](rollback.svg)

| Primeira série local · p95 até o primeiro efeito | P0 | P1 | P2 | P3 | Acima de 5 s | Efeitos |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Controle saudável | 0,399 s | 0,401 s | 0,399 s | 0,402 s | 0 | 480/480 |
| Duas reinicializações planejadas | 0,406 s | 0,408 s | 0,418 s | 0,419 s | 0 | 480/480 |
| Falha induzida e reversão | 0,402 s | 0,403 s | 10,944 s | 11,019 s | 37 | 480/480 |

[Dados](results.json) · [Resumo](summary.json) · [Segunda execução completa](repeat.json) · [Resumo da repetição](repeat-summary.json) · [Gerador do gráfico](../../scripts/plot_rollout.py)

**Repetição.** Uma segunda série recompilou o JAR original, testou os dois leitores diretamente e repetiu os três cenários em ambientes novos. Foram 38 leituras acima do limite com a falha e zero nos dois controles. A reversão foi acionada 5,021 s após o início da observação. Os efeitos pendentes foram confirmados 9,390 s após o disparo. As duas réplicas voltaram a ter partições atribuídas após 14,614 s. Nas duas séries, as **2.880 leituras programadas** tiveram um efeito cada nos respectivos bancos. Os mesmos 480 IDs foram reutilizados em cada cenário. Essa soma exclui as 12 leituras preliminares, os reenvios e os controles inválidos de cada rodada.

<details>
<summary>Uma tentativa adicional ultrapassou o prazo de recuperação</summary>

Entre as duas séries, uma tentativa com falha induzida foi [reprovada pelo limite de 60 s](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/blob/caae01a488539468f6762c387b0477473c69b476/src/test/kotlin/dev/pedro/rollout/RolloutProbe.kt#L126-L129). As duas réplicas voltaram a ter partições atribuídas depois do prazo. A execução terminou antes da conferência final. Excluímos **a tentativa inteira**, inclusive os dois controles aprovados. Não há contagem final de efeitos nem diagnóstico conclusivo da causa desse atraso.

No controle com reinicialização daquela tentativa, o intervalo entre a primeira réplica assumir tudo e as duas voltarem a receber partições passou de 7,878 s para 22,159 s. As 180 leituras enviadas nesses 22,159 s chegaram ao consumidor em menos de 0,901 s cada. O intervalo inclui a inicialização da JVM e a redistribuição das partições. O serviço continuou processando dados.

Na repetição, registramos tempos intermediários mesmo em falhas e empacotamos as classes de teste em um JAR separado, montado para leitura, para reduzir consultas ao diretório do Windows. Na primeira série, as classes de teste estavam em uma pasta montada para leitura. A repetição também confere os dois leitores diretamente. Mantivemos os mesmos dados de entrada, a aplicação, a configuração do grupo, o limite de cinco segundos e o prazo de 60 s. O teste não isola o efeito do empacotamento.

</details>

### Acompanhe uma mensagem retida

Na primeira rodada com falha, `roll-0163` bloqueou a partição 2. Atrás dela, **`roll-0171` no offset 45** já tinha confirmação do Kafka e horário de medição. A próxima posição do grupo ainda era 43. A consulta ao PostgreSQL comprovou que os dois IDs ainda estavam sem leitura e sem recibo. Depois da reversão, `roll-0171` gerou um único efeito **12,910 s após a confirmação do Kafka** e preservou o horário original.

| Tempo desde o primeiro envio | O que observamos |
| ---: | --- |
| 1,871 s | As duas réplicas são B. O produtor começa a incluir o novo campo em ciclos alternados. |
| 6,000 s | Começa a troca da segunda B pela candidata C. Ambas têm partições atribuídas em 15,406 s. |
| 20,007 s | A verificação começa. C trava antes de interpretar uma leitura. |
| 21,008 s | O produtor recebe a confirmação do Kafka para `roll-0171`. |
| 25,046 s | A confirmação mais antiga ainda sem efeito tem 5,038 s. A regra aciona a reversão. |
| 25,052 s | O produtor desativa o campo. O teste registra os 204 IDs já confirmados pelo Kafka. |
| 25,076 s | C é encerrada, 29,8 ms depois do disparo. |
| 33,918 s | O banco confirma o primeiro efeito de `roll-0171`. |
| 34,032 s | Todos os IDs do grupo de 204 têm efeito, 8,986 s após o disparo. |
| 41,529 s | Duas réplicas B voltam a responder por partições, 16,483 s após o disparo. Os envios continuam. |

**Como interpretar os tempos** · A regra mede a espera desde a confirmação do Kafka até a confirmação da transação do consumidor. O p95 começa no primeiro envio e inclui as 120 leituras de cada partição, mesmo fora da janela de observação. O campo `drainUs` no JSON começa quando o produtor desativa o horário, cerca de 5 ms depois do disparo. Os intervalos do gráfico começam no disparo. Uma única réplica conseguiu processar as pendências antes da volta da segunda.

## Como descartamos um atraso anterior

Na [primeira execução do CI após o merge](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/actions/runs/52177619653/job/161347318151), uma espera de cinco segundos foi detectada **5,111 ms** após o início da observação. A réplica C ainda não tinha registrado uma leitura bloqueada. O teste reprovou a tentativa. Uma leitura já estava pendente, mas o registro não mostrou a causa. Uma publicação interrompida era uma hipótese.

Agora, nas paradas planejadas, a réplica B deixa de reservar novas linhas e aguarda as confirmações das próprias publicações no banco. Antes de ativar a falha, o teste rejeita uma espera que já exceda o limite. Só um novo ciclo de envios pode bloquear C. Todas as confirmações pendentes continuam na medição. O disparo precisa vir de uma confirmação recebida após o início da observação em uma partição de C. Mantivemos a queda forçada, a carga e os prazos. [Protocolo atualizado em inglês](rfc.md#additional-checks-after-the-first-ci-run-on-main) · [Testes de concorrência](../../src/test/kotlin/dev/pedro/rollout/PublicationDrainTest.kt)

**Novo ensaio com parada coordenada.** No controle e nas reinicializações planejadas houve, respectivamente, 0 e 0 leituras acima de cinco segundos. Com a falha, foram 43. A regra disparou 5,524 s após o início da observação. Os 208 IDs confirmados até o corte tiveram o primeiro efeito em até 10,395 s após o disparo. A segunda B voltou a ter partições após 15,697 s. Cada cenário terminou com 480 efeitos. Esse ensaio fica separado das duas séries originais e do gráfico. [Dados do novo ensaio](handoff.json) · [Resumo validado](handoff-summary.json)

## Como funciona a reversão

1. **A é a versão original.** O teste compila o JAR anterior e confirma que ele rejeita o novo formato. Em uma tabela populada, a [migração](../../src/main/resources/db/migration/V2__reading_observed_at.sql) encontra um bloqueio e aborta após o limite de dois segundos. Depois de liberar o bloqueio, o teste aplica o SQL duas vezes e confere as quatro leituras antigas com horário desconhecido.
2. **B lê os dois formatos.** A/A, A/B e B/B recebem quatro leituras antigas por etapa. Esses 12 IDs ficam fora da medição. O produtor só começa a enviar o horário quando ambas as réplicas são B e o grupo cobre as quatro partições.
3. **C é B com um atraso exclusivo do teste.** A cada 100 ms, durante uma janela de seis segundos, a sonda observa a leitura confirmada mais antiga ainda sem efeito. Aos cinco segundos de espera, desativa o novo campo, registra as posições, verifica a mensagem retida e remove C. A réplica que ficou assume as quatro partições antes da entrada de outra B.
4. **Preserve os dados ao reverter.** Mantenha a coluna, as posições, os recibos e os marcadores de publicação. Enquanto houver eventos estendidos no histórico, toda imagem de recuperação precisa entender os dois formatos. Em outro ambiente, confira também os consumidores independentes, os processos de reenvio e as imagens de expansão automática.
5. **Confira cada ID.** O teste verifica o horário no banco, os seis campos originais da saída, o recibo e o contador de negócio. Não pode haver perda, efeito duplicado, mensagem válida em quarentena, publicação pendente ou atraso final de consumo. Três reenvios preservam os valores originais, incluindo um horário desconhecido, e registram dois conflitos. Três entradas inválidas separadas geram apenas referências de falha, sem o conteúdo da mensagem.

O [verificador](../../scripts/check_rollout.py) percorre cada linha de `traffic.rows` no formato `[número do ID, partição, offset, envio, confirmação Kafka, efeito, campo presente]`. Os tempos estão em microssegundos no mesmo relógio monotônico. As sequências de dígitos registram contagens e presença de valores por ID. A ausência de um efeito reprova a execução antes do cálculo do p95.

## Como executar na sua máquina

**1. Baixe o projeto.** Para conferir os dados salvos, basta extrair o [ZIP](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/archive/refs/heads/main.zip) e abrir a pasta que contém `pom.xml`. Para reproduzir a migração e a reversão, faça um clone completo. O script precisa do histórico para compilar o JAR original.

```sh
git clone https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab.git
cd ecs-kafka-enrichment-lab
```

**2. Confira as duas séries originais e o ensaio com parada coordenada.** Instale Python 3.10 ou superior. No Windows, substitua `python3` por `python` se necessário. Nenhum pacote adicional é obrigatório.

```sh
python3 -B scripts/check_rollout.py docs/rollout/results.json
python3 -B scripts/check_rollout.py docs/rollout/repeat.json
python3 -B scripts/check_rollout.py docs/rollout/handoff.json
python3 -B scripts/plot_rollout.py docs/rollout/results.json --check docs/rollout/rollback.svg
```

Espere três linhas `PASS` por série e a confirmação de que o gráfico corresponde aos dados. Essa etapa confere as medições salvas. A consulta ao banco só ocorre durante o ensaio com Docker.

**3. Execute com Kafka e PostgreSQL locais.** Instale JDK 21, Maven 3.9+, Git, PowerShell 7.4+ e Docker com contêineres Linux e Compose v2 ou superior. Confira se o Maven usa Java 21. Reserve alguns minutos. A primeira execução baixa as dependências e as imagens públicas.

```sh
java -version
mvn -version
docker compose version
pwsh -NoProfile -NonInteractive -File ./scripts/rollout.ps1
```

Se necessário, acrescente `-Python /caminho/do/python`. O [script](../../scripts/rollout.ps1) roda os testes unitários, compila os dois JARs, compara os contratos e inicia um ambiente descartável por cenário. Procure estas linhas no terminal.

```text
A | original accepted | extended rejected
B | original accepted | extended accepted
PASS | control | 480 effects | ...
PASS | restart | 480 effects | ...
PASS | canary | 480 effects | ...
Verified the release and compatible rollback in target/rollout.json
```

Abra `target/rollout.json` e `target/rollout-summary.json`. O sufixo `.candidate.json` indica uma série ainda sem validação final e `.previous.json` indica uma execução anterior. Para gerar o gráfico da sua máquina, rode `python3 -B scripts/plot_rollout.py target/rollout.json --output target/rollback.svg`. Tempos e partições atribuídas podem variar. O script remove os contêineres e volumes que criou. Copie os resultados que quiser guardar antes de uma nova compilação com `clean`.

## Limites da evidência

Os ensaios locais usam dados sintéticos, um broker, uma API HTTP simulada e dois processos Java no mesmo contêiner isolado. A reinicialização planejada é graciosa e o encerramento de C é forçado. O tempo observado inclui a recuperação do grupo. A garantia de efeito único vale para a transação do consumidor no PostgreSQL. Chamadas externas precisam de proteção própria. A execução dispensa recursos e credenciais da AWS. O ensaio não mede o tempo de uma implantação real no ECS.
