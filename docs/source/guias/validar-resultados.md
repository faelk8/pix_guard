# Validar os resultados

Este guia mostra como conferir, do mais rápido ao mais detalhado, que cada etapa da demo produziu o esperado.
Os exemplos usam o projeto Compose `pixguard-demo`, criado por `make demo`. As imagens vêm de uma execução
real.

## 1. Resumo do terminal

O resumo final da demo confere as contagens de publicação, captura, snapshot, Spark e regra. Veja a saída
esperada em {doc}`../inicio-rapido`.

## 2. Painel

Abra http://localhost:8501, ou a porta definida em `PIXGUARD_DASHBOARD_PORT`. O painel lê manifestos e resumos
gravados no volume e não executa Spark. A tela tem quatro blocos, nesta ordem:

| Bloco no painel | O que mostra | Valores esperados na demo |
|---|---|---|
| Estado da geração | Progresso, volume gravado e horários do gerador | 100.000 de 100.000 eventos |
| Processamento offline — FASE 3 | Contagens por camada e os 20 maiores grupos Gold | Bronze e Silver 100.000; quarentena 0; 3.269 grupos Gold |
| Avaliação da regra — FASE 4 | Matriz de confusão, métricas e amostra de explicações | TP 5.008, FP 0, FN 0, TN 94.992 |
| Transporte Kafka — FASE 2 | Publicação, captura e snapshot exportado | 100.000 confirmados, 0 incertos, 0 não enviados; 100.000 capturados; 100.000 exportados, 0 em quarentena |

Os títulos com "FASE N" vêm do histórico do projeto, resumido em
{ref}`Histórico das fases <historico-fases>`.

Quando um bloco não tem dados, o painel informa a ausência em vez de exibir zeros. Se uma execução posterior
falhar, o painel mantém os números do último sucesso e mostra um aviso.

```{figure} ../_static/images/demo-dashboard-camadas.png
:target: ../_static/images/demo-dashboard-camadas.png
:alt: Seção de processamento do painel: Bronze e Silver com 100.000, duplicatas e quarentena 0, 3.269 grupos Gold e tabela dos maiores grupos.
:width: 80%

Bloco de processamento Spark do painel.
```

```{figure} ../_static/images/demo-dashboard-avaliacao.png
:target: ../_static/images/demo-dashboard-avaliacao.png
:alt: Painel na seção Avaliação da regra: 100.000 eventos avaliados, 5.008 alertas, matriz de confusão com 5.008 alertas corretos, nenhum falso positivo e 94.992 negativos, métricas de 100% e amostra de explicações.
:width: 80%

Bloco de avaliação da regra do painel.
```

```{figure} ../_static/images/demo-dashboard-kafka.png
:target: ../_static/images/demo-dashboard-kafka.png
:alt: Seção Transporte Kafka do painel: publicação concluída com 100.000 produzidos e confirmados, captura com 100.000 coordenadas e snapshot com 100.000 exportados.
:width: 80%

Bloco de transporte Kafka do painel.
```

## 3. Camadas medalhão

Bronze, Silver, Gold e quarentena são Parquet no volume, em
`/data/pixguard/runs/<run_id>/spark-warehouse/`. A demo cria os runs `demo-kafka-001` (entrada vinda do Kafka) e
`demo-offline-001` (JSONL original). O comando abaixo mostra a contagem e as três primeiras linhas de cada
camada do run Kafka:

```bash
COMPOSE_PROJECT_NAME=pixguard-demo docker compose --profile pipeline run --rm --no-deps -T pipeline python - <<'PY'
from pyspark.sql import SparkSession
spark = SparkSession.builder.master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
base = "/data/pixguard/runs/demo-kafka-001/spark-warehouse"
for layer in ("bronze", "silver", "gold", "quarantine"):
    df = spark.read.parquet(f"{base}/{layer}")
    print(f"\n=== {layer.upper()}: {df.count()} linhas")
    df.show(3, truncate=40)
spark.stop()
PY
```

Resultado esperado:

| Camada | Linhas | Conteúdo |
|---|---:|---|
| Bronze | 100.000 | `raw_json` e origem |
| Silver | 100.000 | Evento validado e tipado |
| Gold | 3.269 | Agregados por dia UTC, comerciante, canal e status |
| Quarentena | 0 | Vazia |

Para o caminho offline, troque `demo-kafka-001` por `demo-offline-001`. O significado de cada camada está em
{doc}`../conceitos/pipeline-spark`.

```{figure} ../_static/images/demo-camadas-terminal.png
:target: ../_static/images/demo-camadas-terminal.png
:alt: Saída da inspeção das camadas: Bronze 100.000 linhas, Silver 100.000, Gold 3.269 e quarentena 0, com as primeiras linhas de cada uma.
:width: 100%

Inspeção das camadas medalhão com PySpark.
```

## 4. Mensagens no Kafka

Suba o Console no projeto da demo, abra http://localhost:8080 e entre em **Topics** →
`pixguard.payment_event_v1`. O tópico mostra cerca de 100.000 mensagens e retenção de um dia. O passo a passo
está em {doc}`kafka-console`.

```{figure} ../_static/images/demo-kafka-mensagens.png
:target: ../_static/images/demo-kafka-mensagens.png
:alt: Redpanda Console no tópico pixguard.payment_event_v1: 71,6 MiB, 100.000 mensagens estimadas, retenção de um dia e lista de mensagens JSON.
:width: 100%

Tópico da demo no Redpanda Console.
```

## 5. Avaliação da regra

Para ver como a regra decidiu cada evento, use {doc}`inspecionar-regra`.
