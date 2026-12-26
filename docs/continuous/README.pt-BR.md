# Recuperação do Kafka com tráfego contínuo

[English](README.md) · [Decisão de arquitetura](../adr/0002-continuous-traffic.md) · [Dados brutos](results.json) · [Métricas calculadas](summary.json) · [Como executar](#como-executar)

**A fila terminou vazia nas seis execuções. Durante a recuperação, o atraso dependia da partição.** Nas partições transferidas, a mediana dos p95 foi de **45,062 s** com queda e **0,413 s** no controle. Nas que continuaram com a réplica ativa, foi de **0,411 s** com queda. Comparei os mesmos IDs em três pares locais.

![Atraso de entrada e p95 do tempo até a primeira transação confirmada nos três pares de controle e queda.](traffic.svg)

O eixo horizontal mostra os segundos desde o início do fluxo. A faixa amarela vai da observação da saída da réplica à identificação de um único consumidor com as quatro partições. O traço laranja acompanha as partições transferidas. O verde acompanha as que ficaram com a réplica ativa. Cada ponto mostra o maior atraso observado no grupo, em registros.

## Quais leituras esperaram mais?

Em cada queda, separei as partições pelo dono anterior. Para cada grupo, selecionei os IDs enviados pela primeira vez dentro da janela destacada. Comparei os mesmos IDs no controle, independentemente de qual réplica os processou. O tempo vai da primeira tentativa de envio até o retorno da primeira transação que gravou o recibo e incrementou o contador. Um reenvio preserva o instante inicial.

| Par | Transferidas | IDs | p95 controle (s) | p95 queda (s) | IDs mantidos | p95 controle (s) | p95 queda (s) |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 + 1 | 188 | 0,413 | 45,314 | 188 | 0,413 | 0,411 |
| 2 | 0 + 1 | 182 | 0,415 | 43,736 | 182 | 0,413 | 0,416 |
| 3 | 0 + 1 | 188 | 0,388 | 45,062 | 188 | 0,387 | 0,400 |

**Decisão operacional.** Eu verificaria primeiro a posse e as posições de entrada por partição. O pico nas partições transferidas chegou a 106 registros, contra 3 nas que permaneceram com a réplica ativa. Uma leitura que ainda espera o consumidor não chegou à tabela de saída. Alterar o intervalo de publicação não resolveria essa espera. [Veja o roteiro de diagnóstico](../operations.md#a-reading-is-late-during-worker-recovery).

## O que se recuperou e em quanto tempo?

| Par | Réplica encerrada | Posse (s) | SQL (s) | Pico no controle | Pico com queda P0 / P1 / P2 / P3 | Offsets (s) | Efeitos (s) |
| --- | --- | ---: | ---: | ---: | --- | ---: | ---: |
| 1 | worker-a | 46,934 | 44,067 | 1 | 105 / 106 / 3 / 3 | 1,737 | 1,739 |
| 2 | worker-a | 45,872 | 43,727 | 1 | 102 / 103 / 1 / 1 | 1,100 | 1,091 |
| 3 | worker-a | 46,649 | 44,249 | 1 | 103 / 104 / 2 / 2 | 1,932 | 1,625 |

- **Posse** mede o intervalo entre a sonda observar a saída e encontrar o grupo estável com uma réplica responsável pelas quatro partições. A observação da saída ocorre depois do encerramento efetivo.
- **SQL** mede o intervalo entre a saída registrada pelo Docker e o horário da transação que marcou a publicação da leitura isolada. A reserva de 45 segundos já corria antes da queda. A redistribuição do Kafka e a confirmação da retentativa podem acontecer em qualquer ordem. Somar os tempos distorceria a leitura.
- **Pico** é o maior valor amostrado da diferença entre a posição final do log e o próximo offset confirmado pelo grupo. A sonda consulta o grupo antes do fim do log. Podem ocorrer novas entradas entre as consultas e picos fora das amostras.
- **Offsets e efeitos** medem a espera adicional depois da posse. Para cada partição, fixei a posição seguinte aos envios já reconhecidos naquele momento. Acompanhei quando o grupo alcançou essa posição e quando todos os IDs correspondentes produziram o primeiro efeito. A tabela mostra o maior tempo entre as partições. Uma condição já satisfeita vale zero. Os envios continuaram durante essa verificação.

A mediana do intervalo observado até a nova posse foi de 46,649 s. A espera adicional mediana pelos efeitos do conjunto fixado no corte foi de **1,625 s**. O conjunto considera os envios reconhecidos até o corte. Leituras que chegaram depois continuaram a ser processadas.

## Como validar a integridade?

Antes de medir, o ensaio aquece as quatro partições e confere quatro efeitos excluídos das contagens. A primeira consulta HTTP retorna 503 e a retentativa tem sucesso. Em seguida, a sonda isola `fail-0001`. A primeira cópia já chegou ao consumidor de saída quando o teste encerra o publicador antes da confirmação no PostgreSQL. O script selecionou o publicador que chegou à barreira. Nas três quedas iniciais foi a `worker-a`, então esta série cobre apenas um sentido da transferência.

A cada meio segundo, o produtor envia uma nova leitura por partição. A cada dez ciclos, repete as quatro primeiras daquele bloco. Cada execução contém uma leitura isolada, 720 leituras novas em 90 segundos e 72 reenvios idênticos. A semente é `4217`.

| Rodada | Entradas | IDs únicos | Saídas Kafka | Recibos | Incrementos | Atraso final | Pendentes / quarentena |
| --- | ---: | ---: | ---: | ---: | ---: | --- | --- |
| Cada controle | 793 | 721 | 721 | 721 | 721 | 0 / 0 / 0 / 0 | 0 / 0 |
| Cada queda | 793 | 721 | 722 | 721 | 721 | 0 / 0 / 0 / 0 | 0 / 0 |

O [consumidor de exemplo](../../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) grava o recibo pelo ID do evento e atualiza o contador na mesma transação. A garantia de um único efeito vale para esse contador enquanto o recibo existir. Uma operação externa exigiria controle próprio.

| Par | IDs novos enviados e reconhecidos na janela, P0 / P1 / P2 / P3 | Offsets da leitura isolada | Amostras completas no controle | Amostras completas na queda | IDs novos após as duas verificações, P0 / P1 / P2 / P3 |
| --- | --- | ---: | ---: | ---: | --- |
| 1 | 94 / 94 / 94 / 94 | 4, 189 | 182/182 | 182/182 | 79 / 78 / 81 / 81 |
| 2 | 91 / 91 / 91 / 91 | 4, 191 | 182/182 | 182/182 | 81 / 81 / 83 / 83 |
| 3 | 94 / 94 / 94 / 94 | 4, 189 | 182/182 | 182/182 | 81 / 79 / 82 / 82 |

A sonda encontrou **1092 de 1092 intervalos completos**. A maior diferença entre duas amostras foi de 585,6 ms. O maior atraso do produtor em relação ao cronograma foi de 17,3 ms. Cada partição recebeu e confirmou entre 91 e 94 IDs novos durante as janelas observadas nas três quedas.

<details>
<summary>Dados por partição e critérios de rejeição</summary>

Os tempos estão em segundos. A primeira coluna de p95 usa os mesmos IDs no controle. Os demais tempos se referem à queda. A posição de corte inclui reenvios.

| Par | Part. | Posse | IDs | p95 controle | p50 | p95 | Máx. | Pico | Corte | Offsets | Efeitos |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | P0 | Transferida | 94 | 0,412 | 24,150 | 45,235 | 47,231 | 105 | 109 | 1,238 | 0,988 |
| 1 | P1 | Transferida | 94 | 0,413 | 24,917 | 45,812 | 47,784 | 106 | 108 | 1,737 | 1,739 |
| 1 | P2 | Mantida | 94 | 0,411 | 0,224 | 0,411 | 0,444 | 3 | 108 | 0,236 | 0,066 |
| 1 | P3 | Mantida | 94 | 0,416 | 0,224 | 0,412 | 0,446 | 3 | 108 | 0,236 | 0,067 |
| 2 | P0 | Transferida | 91 | 0,415 | 23,302 | 43,736 | 45,733 | 102 | 107 | 1,100 | 0,627 |
| 2 | P1 | Transferida | 91 | 0,416 | 23,784 | 44,081 | 46,056 | 103 | 106 | 1,100 | 1,091 |
| 2 | P2 | Mantida | 91 | 0,413 | 0,222 | 0,415 | 0,431 | 1 | 106 | 0,099 | 0,000 |
| 2 | P3 | Mantida | 91 | 0,415 | 0,223 | 0,416 | 0,432 | 1 | 106 | 0,099 | 0,000 |
| 3 | P0 | Transferida | 94 | 0,387 | 23,825 | 44,756 | 46,752 | 103 | 108 | 0,931 | 0,931 |
| 3 | P1 | Transferida | 94 | 0,389 | 24,631 | 45,548 | 47,519 | 104 | 107 | 1,932 | 1,625 |
| 3 | P2 | Mantida | 94 | 0,386 | 0,237 | 0,399 | 0,417 | 2 | 107 | 0,432 | 0,176 |
| 3 | P3 | Mantida | 94 | 0,389 | 0,238 | 0,403 | 0,418 | 2 | 107 | 0,432 | 0,178 |

O [verificador independente](../../scripts/check_continuous.py) reconstrói a carga e confere cada ID, posição, efeito e recibo. O p95 usa o posto inteiro imediatamente igual ou superior a 95% da quantidade de observações. A mediana em amostras pares é a média dos dois valores centrais.

O controle precisa terminar os efeitos e confirmar as posições até 92 segundos. Um atraso de envio acima de dois segundos, um ACK após 92 segundos, uma amostra final incompleta ou falhas de integridade invalidam a série. Exige-se tráfego novo nas quatro partições durante a janela e depois da recuperação.

A sonda consulta as posições a cada 500 ms. O verificador exige 95% das janelas completas no total e nos intervalos inteiros durante a recuperação, ao menos uma amostra completa dentro desse período e lacunas de até dois segundos por partição. Posições desconhecidas e intervalos sem amostra interrompem a curva afetada. Esses limites validam o ensaio local.

</details>

## E se a outra réplica parar?

Repeti o guia de um par em um [clone limpo da revisão 2182ab55](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/2182ab55888db0b0f491dbc0238240fe92355838). Desta vez, a `worker-b` publicou a leitura que acionou a interrupção. Quando ela parou, a `worker-a` assumiu P2 e P3. **O atraso passou de P0 e P1 para P2 e P3.** O [par adicional](reproduction.json) ficou fora do gráfico e das medianas dos três pares iniciais.

| Partições | IDs | p95 no controle | p95 com queda | Pico de atraso por partição |
| --- | ---: | ---: | ---: | ---: |
| P2 + P3 · transferidas | 176 | 0,197 s | 42,601 s | 99 / 100 |
| P0 + P1 · mantidas | 176 | 0,198 s | 0,409 s | 1 / 1 |

Cada partição recebeu 88 IDs novos durante a recuperação observada. A sonda observou a réplica ativa com todas as quatro partições após 43,952 s. A queda gerou 722 saídas e 721 incrementos, um por ID. As duas execuções terminaram com atraso zero. O teste identifica o publicador durante a execução, então qualquer uma das réplicas pode ser interrompida em outra rodada. Este par cobre o sentido inverso. Uma única repetição é insuficiente para comparar o desempenho dos dois sentidos.

## Como executar

[Baixe e prepare o projeto](../../README.pt-BR.md#1-baixe-o-projeto). Na raiz, estes comandos exigem apenas Python 3.10 ou superior. No Windows, use `python` ou o caminho do executável se necessário.

```sh
python3 -B scripts/check_continuous.py docs/continuous/results.json
python3 -B scripts/check_continuous.py docs/continuous/reproduction.json --pairs 1
python3 -B scripts/plot_continuous.py docs/continuous/results.json --check docs/continuous/traffic.svg
```

Para medir novamente, use JDK 21, Maven 3.9+, PowerShell 7.4+ e Docker com contêineres Linux. São seis ambientes isolados em sequência. Os fluxos de 90 segundos somam nove minutos, além do tempo de compilação, preparação e limpeza.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/continuous.ps1 -Pairs 3
python3 -B scripts/check_continuous.py target/continuous.json --summary target/summary.json
python3 -B scripts/plot_continuous.py target/continuous.json --output target/traffic.svg
```

Espere `PASS | Continuous traffic | 3 matched pairs` e abra `target/traffic.svg` no navegador. O [guia rápido](../../README.pt-BR.md#mantenha-o-tráfego-durante-a-recuperação) cobre um par. O CI confere as evidências arquivadas e executa um par novo separadamente.

## Ambiente e limites

Medi os três pares iniciais em 26 de dezembro de 2026 UTC, na [revisão 74e41faf](https://github.com/PedroOliveira15/ecs-kafka-enrichment-lab/tree/74e41faf2036f8e51887554557de6469fccb8f0a). A versão publicada também valida a cobertura das amostras e só promove o arquivo final depois da última verificação. A carga e a sonda são as mesmas. O [teste anterior](../failover/README.md) permanece independente.

Usei JDK 21.0.2, Maven 3.9.11, PowerShell 7.7.0 e Python 3.12.16. O Docker 29.9.3 com Compose 5.7.1 informou 16 CPUs virtuais e 15,6 GiB. A [configuração local](../../compose.yaml) inclui um broker Kafka 4.4.0, PostgreSQL 17.12 e uma API HTTP simulada. Em cada par, o controle veio antes da queda. Os tempos incluem a própria sonda. Este ensaio local não estabelece prazo de recuperação no ECS, disponibilidade em produção nem tolerância a falhas do broker. Nenhum recurso da AWS foi provisionado e nenhum modelo foi chamado.
