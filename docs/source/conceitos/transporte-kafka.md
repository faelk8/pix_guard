# Transporte Kafka

Esta página explica como o lote sai do JSONL, passa pelo Kafka e volta como um arquivo finito para o Spark.
São quatro etapas: publicação, captura, exportação e garantias.

```{mermaid}
flowchart TB
  JSONL[events.jsonl] --> PUB[pixguard publish]
  PUB --> TOPICO[Tópico no Kafka]
  PUB --> REC[Recibos e manifesto]
  TOPICO --> CAP[pixguard capture]
  CAP --> SEG[Segmento durável]
  SEG --> EXP[pixguard export-capture]
  EXP --> SNAP[Snapshot e quarentena]
```

## Publicação com recibos

`pixguard publish` lê o JSONL e envia cada evento ao tópico `pixguard.payment_event_v1`.

* A chave da mensagem é o `event_id` e o valor é o evento sem alteração.
* Os headers identificam o lote (`source_batch_id`), o SHA-256 da fonte (`source_sha256`), o ordinal da linha
  (`source_ordinal`) e a versão do transporte (`transport_version`).
* O produtor usa `enable.idempotence` e `acks=all`.
* Cada entrega confirmada pelo broker vira um recibo em `publications/<batch-id>/receipts-*.json`.
* O manifesto separa três contagens: `confirmed`, `uncertain` (envio sem confirmação) e `not_sent`.

Uma publicação só termina como `completed` se todas as entregas foram confirmadas.

## Captura durável

`pixguard capture` lê uma faixa fixa de offsets `[start, end)` de uma partição. O fim é exclusivo: com
`--start 0 --end 100000`, a captura cobre os offsets de 0 a 99.999.

* Cada registro guarda chave, valor, headers, timestamp e a coordenada `(cluster, tópico, partição, offset)`.
* O segmento (`records.jsonl`) e o manifesto são gravados e sincronizados em disco (`fsync`) **antes** do commit
  do offset no Kafka. Uma falha entre os dois passos nunca perde registros.
* Uma reentrega do mesmo offset é deduplicada pela coordenada.
* Repetir o comando com o mesmo ID, tópico, partição e faixa retoma a captura da última posição durável.

## Snapshot com proveniência e quarentena

`pixguard export-capture` valida a captura concluída e grava um snapshot imutável em
`captures/<capture-id>/snapshots/<snapshot-id>/`:

* `events.jsonl` tem um evento por linha, em serialização canônica e ordenado por identificador de evento;
* `quarantine.jsonl` recebe registros que não podem entrar no snapshot;
* `manifest.json` registra a captura de origem e as contagens.

Registros que não são UTF-8, tombstones, mensagens com várias linhas e metadados de transporte inválidos vão
para a quarentena de transporte. JSON de uma linha que viola o contrato `payment_event_v1` segue para a
quarentena de contrato. Duplicatas equivalentes são removidas. Nenhum byte some sem registro.

A reconciliação fecha com `physical = exported + duplicates + transport_quarantine + contract_quarantine`.
Na demo, as 100.000 posições físicas viram 100.000 eventos exportados e as demais contagens ficam em zero.

Por causa da serialização canônica, o arquivo exportado e o original podem conter os mesmos eventos e ter
SHA-256 diferentes. Igualdade de bytes e equivalência de eventos são verificações distintas.

## Garantias

| Situação | Comportamento |
|---|---|
| Publicação interrompida | Os recibos e o manifesto indicam o que foi confirmado, incerto e não enviado. |
| Republicar com novo `--batch-id` | Acrescenta posições ao tópico e pode duplicar registros. |
| Captura interrompida | Retoma com os mesmos parâmetros, a partir da posição durável. |
| Offset já expirado pela retenção | A captura falha; não há fallback silencioso. |
| Replay | É uma nova captura da mesma faixa, com novos IDs de captura e snapshot. Não republica eventos. |

O aceite de recuperação cobre falhas injetadas antes e depois do `fsync`, depois do commit Kafka e por falta
de espaço, além de offset expirado e broker indisponível. Os procedimentos estão no
{download}`runbook <../../runbooks/fase-5.md>`. As decisões por trás deste desenho estão em
{download}`ADR 0006 <../../adr/0006-fase2-kafka-streaming.md>` e
{download}`ADR 0007 <../../adr/0007-cliente-kafka-python.md>`. O alcance dessas garantias está em
{doc}`limites`.
