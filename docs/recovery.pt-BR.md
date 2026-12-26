# Dois offsets no Kafka, uma leitura contabilizada

[English](recovery.md) · **Português (Brasil)** · [Dados do teste](recovery.tsv) · [Como executar](../README.pt-BR.md#2-execute-o-serviço-localmente)

O Kafka aceitou uma leitura sintética de rede no offset **35**. O banco desfez a atualização que marcaria a publicação na outbox. Na segunda tentativa, o Kafka aceitou a mesma chave e os mesmos dados no offset **36**. O contador no PostgreSQL aumentou **uma única vez**.

Uma nova publicação recebe outro offset. Quando o consumidor reinicia, ele também pode reler um offset antigo. O [consumidor de exemplo](../src/test/kotlin/dev/pedro/network/ReadingInbox.kt) identifica a leitura pelo `eventId`, que permanece igual nas duas situações.

## O que aconteceu

O [teste](../src/test/kotlin/dev/pedro/network/RecoveryProbe.kt) começa depois da [verificação dos lotes](verification.md). A partição 0 de `network.enriched.v1` já contém 35 registros. O novo grupo começa no offset 35. O teste envia somente uma leitura, `evt-recovery`, no offset 3 do tópico de entrada. Os dados da tabela vêm do [TSV registrado](recovery.tsv).

| Etapa | Registro | Fim do log | Grupo | Tentativas | Pendências | Recibos | Contador |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Confirmação desfeita | 35 | 36 | 35 | 1 | 1 | 0 | 0 |
| Nova publicação | 36 | 37 | 35 | 2 | 0 | 0 | 0 |
| Incremento desfeito | 35 | 37 | 35 | 2 | 0 | 0 | 0 |
| Incremento confirmado | 35 | 37 | 35 | 2 | 0 | 1 | 1 |
| Releitura do mesmo offset | 35 | 37 | 36 | 2 | 0 | 1 | 1 |
| Leitura da segunda publicação | 36 | 37 | 37 | 2 | 0 | 1 | 1 |

A coluna de registro identifica o offset de saída observado ou processado. A coluna do grupo mostra o **próximo** offset salvo no Kafka. Um leitor acompanha as duas publicações sem avançar a posição salva do grupo. O fim do log passa de 35 para 37. Reabrir o consumidor mantém o log intacto.

## Como interpretar o resultado

1. **Falha na confirmação da publicação.** O [publicador](../src/main/kotlin/dev/pedro/network/OutboxPublisher.kt) só pede a atualização no banco depois do aceite do Kafka. Um [gatilho SQL exclusivo do teste](../src/test/resources/recovery.sql) rejeita a primeira confirmação desse ID. Uma sequência registra a execução do gatilho mesmo após o rollback. O teste lê o primeiro registro no Kafka e confere que a linha segue pendente no banco.
2. **Nova publicação.** O [teste](../src/test/kotlin/dev/pedro/network/RecoveryFixture.kt) remove o gatilho e antecipa o vencimento apenas dessa reserva. O worker volta a reservar a linha e confirma a segunda tentativa. O teste compara as chaves e os bytes dos dois registros e verifica que a outbox ficou sem pendências. A duração normal da reserva permanece em 45 segundos.
3. **Falha no consumidor.** Um segundo gatilho força o rollback depois da escrita do contador. O teste confere o código SQL esperado, zero recibos e zero incrementos. O próximo offset salvo continua em 35. Assim, a aplicação pode tentar de novo.
4. **Reinício após o commit.** O consumidor grava o recibo e o incremento em uma única transação. Ele fecha antes de confirmar o offset. Ao reabrir o grupo, o consumidor retoma no 35 sem reposicionamento manual. Identifica o recibo, confirma 36, reconhece a segunda publicação e confirma 37. A confirmação automática está desativada.

Um controle separado chama o mesmo consumidor diretamente com dois IDs diferentes para outro equipamento. O contador chega a dois. Reutilizar um dos IDs com outra latência gera conflito. Repetir a leitura original preserva o resultado. Esses controles não acrescentam offsets ao Kafka.

## Como reproduzir

Siga as [instruções de download e instalação](../README.pt-BR.md#1-baixe-o-projeto). Na raiz do projeto, execute o mesmo modo de integração usado no CI.

```sh
pwsh -NoProfile -NonInteractive -File ./scripts/verify.ps1 -Monitoring Check
```

Procure a linha `PASS | Recovery | 2 Kafka offsets | 1 receipt | 1 counter increment | 0 pending`. O script gera `target/recovery.tsv` e compara cada linha, em ordem, com a [evidência publicada](recovery.tsv). A execução padrão também testa as falhas. O modo interativo `Explore` pula essa etapa. Apenas o processo descartável de teste monta as classes de teste. A execução dispensa credenciais AWS.

**Alcance da prova.** A publicação admite reentregas. A proteção contra duplicação cobre o recibo e o contador na mesma transação PostgreSQL enquanto o [recibo](../src/test/resources/inbox.sql) existir. Uma chamada HTTP externa exigiria sua própria chave de idempotência. A demonstração usa um broker, uma partição e um worker. Ela força falhas SQL e fecha o consumidor em um ponto específico. O [experimento com duas réplicas](../README.pt-BR.md#teste-a-queda-de-uma-réplica) cobre a interrupção abrupta do processo e a redistribuição de quatro partições. Ambos os testes usam um único broker.
