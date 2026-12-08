# Artefatos no volume

Esta página lista os caminhos gravados em `/data/pixguard` (volume `pixguard_data`) e os campos principais de
cada manifesto. Os manifestos são JSON e o painel lê somente os de status `completed`.

## Estrutura

```text
/data/pixguard/
├── events.jsonl
├── events.manifest.json
├── publications/<batch-id>/
│   ├── manifest.json
│   ├── receipts-NNNNNNNN.json
│   └── source.jsonl
├── captures/<capture-id>/
│   ├── manifest.json
│   ├── records.jsonl
│   └── snapshots/<snapshot-id>/
│       ├── manifest.json
│       ├── events.jsonl
│       └── quarantine.jsonl
├── runs/<run_id>/
│   ├── manifest.json
│   ├── dashboard-summary.json
│   ├── input-snapshot.jsonl
│   ├── sdp/
│   └── spark-warehouse/{bronze,silver,gold,quarantine,classified,conflicting_ids}/
└── analysis-runs/<analysis_run_id>/
    ├── manifest.json
    ├── protocol.json
    ├── source-manifest.json
    ├── source-files.json
    ├── metrics.json
    ├── dashboard-summary.json
    ├── predictions/
    └── evaluation/
```

Os diretórios de lock (`locks/`, `analysis-locks/`) e os arquivos `.lock` servem ao controle de concorrência sobre o
mesmo ID.

## Gerador: `events.manifest.json`

| Campo | Significado |
|---|---|
| `status` | `running`, `completed`, `failed` ou `interrupted` |
| `count_requested`, `count_written` | Eventos pedidos e gravados |
| `progress` | Fração de 0 a 1 |
| `bytes_written`, `sha256` | Tamanho e hash do JSONL |
| `seed`, `scenario_counts` | Seed e contagem por cenário |
| `started_at`, `finished_at`, `elapsed_seconds` | Horários em UTC e duração |

## Publicação: `publications/<batch-id>/manifest.json`

| Campo | Significado |
|---|---|
| `status` | Estado da publicação; `completed` só se tudo foi confirmado |
| `total` | Eventos da fonte |
| `confirmed`, `uncertain`, `not_sent` | Entregas confirmadas, incertas e não enviadas |
| `source_sha256` | Hash do JSONL publicado |
| `topic`, `cluster_id` | Tópico e identidade do cluster |
| `topic_configuration` | Partições, replicação, política de limpeza e retenção |

Cada `receipts-*.json` lista, por evento confirmado, `event_id`, `partition`, `offset`, `source_ordinal` e
`payload_sha256`. O arquivo `source.jsonl` é a cópia imutável da fonte.

## Captura: `captures/<capture-id>/manifest.json`

| Campo | Significado |
|---|---|
| `status` | Estado da captura |
| `topic`, `partition`, `cluster_id` | Origem dos registros |
| `start`, `end` | Faixa de offsets; `end` é exclusivo |
| `count` | Registros capturados |
| `last_confirmed_offset` | Último offset durável |
| `segment` | `path`, `sha256` e `size_bytes` de `records.jsonl` |

## Snapshot: `snapshots/<snapshot-id>/manifest.json`

| Campo | Significado |
|---|---|
| `status` | Estado da exportação |
| `capture` | Origem: cluster, tópico, partição, faixa e `segment_sha256` |
| `counts` | `physical`, `exported`, `duplicates`, `transport_quarantine`, `contract_quarantine` |
| `reconciliation` | Fórmula e `passed` |
| `events_sha256`, `quarantine_sha256` | Hashes de `events.jsonl` e `quarantine.jsonl` |
| `outputs` | Nomes dos arquivos de saída |

## Run Spark: `runs/<run_id>/manifest.json`

| Campo | Significado |
|---|---|
| `status` | `completed` ou `failed` |
| `input` | `path`, `rows`, `sha256`, `snapshot_path` e `snapshot_bytes` |
| `counts` | `bronze`, `silver_unique`, `duplicates_removed`, `quarantine`, `gold` |
| `reconciliation` | `input = unique_valid + duplicates + quarantine` e `passed` |
| `outputs` | Caminho de cada dataset sob `spark-warehouse/` |
| `dashboard` | Caminhos do resumo e do Gold, com `gold_rows` e os 20 maiores grupos |
| `pipeline_version`, `schema_version` | Versões do pipeline e do contrato |
| `started_at`, `finished_at`, `elapsed_seconds` | Horários em UTC e duração |

## Análise: `analysis-runs/<analysis_run_id>/manifest.json`

| Campo | Significado |
|---|---|
| `status` | `completed` ou falha |
| `source_run_id`, `source_manifest_sha256` | Run Spark avaliado e hash do manifesto copiado |
| `rule` | `rule_id`, `rule_version`, `operator`, `threshold_brl` e `feature_columns` |
| `protocol_id` | `fixed_simulator_conformance_v1` |
| `counts` | `TP`, `FP`, `FN`, `TN`, `P`, `N`, `Nneg`, `alerts`, `predictions`, `evaluation`, `source_silver` |
| `reconciliation` | `Silver = predictions = evaluation = TP+FP+FN+TN` e `passed` |
| `artifacts` | Lista de arquivos com `path`, `sha256` e `size_bytes` |
| `resources` | Memória de pico e limite do container |

Os arquivos auxiliares são `protocol.json` (protocolo e regra), `source-files.json` (SHA-256 dos Parquet Silver
no início da análise) e `metrics.json` (métricas da regra e da baseline sempre negativo, cada uma com `defined`,
`reason` e `value`).
