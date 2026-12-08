# Executar etapa por etapa

Este guia executa manualmente os mesmos passos da demo, com um projeto Compose próprio. Use-o para inspecionar
cada saída antes de seguir. O {download}`runbook operacional <../../runbooks/fase-5.md>` complementa o guia com
os hashes de referência, a comparação Gold por grupo, o replay da faixa e o aceite de recuperação.

Execute todos os blocos na raiz do repositório e no mesmo terminal Bash.

## 1. Preparar o ambiente

Escolha um nome de projeto Compose **inédito**, para começar com volumes vazios e offsets Kafka em zero.

```bash
export COMPOSE_PROJECT_NAME=pixguard-etapas
export PIXGUARD_KAFKA_TOPIC=pixguard.payment_event_v1
export PIXGUARD_KAFKA_BOOTSTRAP_SERVERS=kafka:9092
batch=etapas-001
capture=etapas-001
snapshot=etapas-001
offline_run=etapas-offline-001
kafka_run=etapas-kafka-001
analysis_a=etapas-analise-001
analysis_b=etapas-analise-002
data=/data/pixguard
original=$data/events.jsonl
exported=$data/captures/$capture/snapshots/$snapshot/events.jsonl

docker compose config --quiet
docker compose --profile pipeline build app pipeline
docker compose run --rm --no-deps app pixguard check-storage
docker compose up -d --wait kafka
docker compose run --rm --no-deps kafka-topic-init
docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server kafka:9092 --topic "$PIXGUARD_KAFKA_TOPIC" --time latest
```

O último comando deve mostrar `pixguard.payment_event_v1:0:0`. Se o offset for diferente de zero, o tópico já
tem histórico: use outro nome de projeto. Para usar outra porta no painel, exporte `PIXGUARD_DASHBOARD_PORT`
antes da etapa 5.

## 2. Gerar, publicar e capturar

```bash
docker compose run --rm --no-deps app pixguard generate --seed 42 --count 100000 --output "$original"
docker compose run --rm --no-deps app pixguard publish --input "$original" --batch-id "$batch" --timeout 1800
docker compose run --rm --no-deps app pixguard capture --capture-id "$capture" \
  --topic "$PIXGUARD_KAFKA_TOPIC" --partition 0 --start 0 --end 100000
docker compose run --rm --no-deps app pixguard export-capture --capture-id "$capture" --snapshot-id "$snapshot"
```

Cada comando imprime seu manifesto em JSON. Confira antes de seguir:

| Etapa | Esperado |
|---|---|
| `publish` | `status` `completed`, `confirmed` 100000, `uncertain` 0, `not_sent` 0 |
| `capture` | `status` `completed`, `count` 100000 |
| `export-capture` | `physical` e `exported` 100000; reconciliação aprovada; `duplicates`, `transport_quarantine` e `contract_quarantine` em 0 |

O parâmetro `--end` é exclusivo: `--start 0 --end 100000` cobre os offsets de 0 a 99.999.

## 3. Processar no Spark

```bash
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-pipeline dry-run --input "$original"
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-pipeline process \
  --input "$original" --run-id "$offline_run"
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-pipeline process \
  --input "$exported" --run-id "$kafka_run"
```

O `dry-run` valida o grafo declarado sem materializar as camadas. Cada `process` grava
`runs/<run_id>/manifest.json`. Os dois runs devem registrar Bronze e Silver 100.000, quarentena 0 e Gold 3.269.
No run Kafka, `input.sha256` deve ser igual a `events_sha256` do snapshot. No run offline, deve ser igual a
`source_sha256` da publicação.

## 4. Avaliar a regra

Use a mesma Silver nas duas avaliações. A comparação verifica manifestos, protocolo, métricas e as tabelas de
previsões e avaliação.

```bash
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-analysis evaluate \
  --source-run-id "$kafka_run" --analysis-run-id "$analysis_a"
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-analysis evaluate \
  --source-run-id "$kafka_run" --analysis-run-id "$analysis_b"
docker compose --profile pipeline run --rm --no-deps pipeline pixguard-analysis compare \
  --left "$analysis_a" --right "$analysis_b"
```

Esperado: TP 5.008, FP 0, FN 0, TN 94.992 nas duas avaliações e `equivalent` `true` na comparação.

## 5. Subir o painel

```bash
docker compose up -d --wait dashboard
docker compose exec -T dashboard python -c \
  'from urllib.request import urlopen; print(urlopen("http://127.0.0.1:8501/_stcore/health", timeout=5).read().decode())'
```

O healthcheck deve responder `ok`. Abra http://localhost:8501 e confira os blocos descritos em
{doc}`validar-resultados`.

## 6. Encerrar

Com o mesmo `COMPOSE_PROJECT_NAME`, `docker compose --profile pipeline down` para os serviços e preserva os
volumes. Para descartar também os dados, confira o projeto com `docker compose ls -a` e use
`docker compose --profile pipeline down --volumes --remove-orphans`.
