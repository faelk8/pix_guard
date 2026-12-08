# Pipeline Spark

Esta página explica as camadas Bronze, Silver e Gold, a quarentena, o `run_id` imutável e a localização dos
dados no volume. O Spark Declarative Pipelines (SDP) declara os datasets e suas dependências. O processamento é
sempre em lote, sobre um arquivo JSONL finito.

```{mermaid}
flowchart LR
  IN[JSONL de entrada] --> B[Bronze]
  B --> V{Contrato válido?}
  V -->|sim| S[Silver]
  V -->|não| Q[Quarentena]
  S --> G[Gold]
```

## Camadas

| Camada | Conteúdo | Regras |
|---|---|---|
| Bronze | Linhas brutas (`raw_json`) com a origem | Preserva a entrada para auditoria |
| Silver | Eventos válidos e únicos | Valida `payment_event_v1`, guarda horários em UTC e valores BRL como `Decimal`; cópias equivalentes do mesmo `event_id` viram uma linha |
| Gold | Agregados de contagem e valor | Agrupa por dia UTC, comerciante, canal e status; não usa `ground_truth` |
| Quarentena | Registros rejeitados, com motivo | Recebe JSON inválido, violações do contrato e todos os registros de um `event_id` com payloads divergentes |

As camadas são níveis de organização dos arquivos, não serviços. Um grupo de `event_id` com payloads
diferentes vai inteiro para a quarentena: o pipeline não escolhe um vencedor.

O pipeline também materializa os datasets de apoio `classified` e `conflicting_ids`, usados na classificação.

## Execução

`pixguard-pipeline dry-run` valida o grafo declarado sem materializar o resultado. `pixguard-pipeline process`
faz o `dry-run` e depois a materialização. Os comandos estão em {doc}`../referencia/comandos`.

O `process` segue esta ordem:

1. copia a entrada para `input-snapshot.jsonl`, em blocos de até 1 MiB, e calcula o SHA-256 durante a cópia;
2. executa o SDP lendo somente essa cópia;
3. confere a reconciliação `input = unique_valid + duplicates + quarantine`;
4. verifica de novo a cópia e o original; se a origem mudou, o run termina como `failed`;
5. grava o manifesto de forma atômica.

## `run_id` imutável

Cada execução recebe um `run_id` e um warehouse próprio. Reexecutar exige um ID novo: o pipeline recusa um ID
já usado, em vez de sobrescrever resultados. Sem `--run-id`, o comando cria um UUID. O ID aceita letras,
números, hífen e sublinhado, com até 64 caracteres, começando por letra ou número.

Não há alias `latest` nem limpeza automática de runs. O painel escolhe o manifesto `completed` com o
`finished_at` mais recente. Uma falha posterior não substitui esse resultado.

## Onde ficam os dados

Tudo fica no volume `pixguard_data`, em `/data/pixguard/runs/<run_id>/`:

```text
runs/<run_id>/
├── manifest.json
├── dashboard-summary.json
├── input-snapshot.jsonl
├── sdp/
└── spark-warehouse/
    ├── bronze/
    ├── silver/
    ├── gold/
    ├── quarantine/
    ├── classified/
    └── conflicting_ids/
```

Os campos de cada manifesto estão em {doc}`../referencia/artefatos`. Para consultar as camadas, veja
{doc}`../guias/validar-resultados`.

## Resultado de referência

Com a seed 42 e 100.000 eventos, os caminhos Kafka e offline produzem o mesmo resultado:

| Medida | Valor |
|---|---:|
| Bronze | 100.000 |
| Silver | 100.000 |
| Duplicatas removidas | 0 |
| Quarentena | 0 |
| Grupos Gold | 3.269 |
| Soma BRL em `Decimal` | R$ 245.449.133,57 |

A comparação completa dos Parquet Gold, nos dois sentidos, não encontrou diferenças por grupo. Esse
procedimento está no {download}`runbook <../../runbooks/fase-5.md>`.
O alcance desse resultado está em {doc}`limites`.
