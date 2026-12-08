# Contrato do evento `payment_event_v1`

Esta página descreve os campos do evento e as regras de validação. A fonte é `src/pixguard_ai/domain/events.py`.
O contrato é estrito: todos os campos são obrigatórios e não nulos, e campos desconhecidos são rejeitados.

## Exemplo

```json
{
  "schema_version": "payment_event_v1",
  "event_id": "55033c7a-506a-5642-ba85-07da5f32c230",
  "event_time": "2025-01-01T00:00:00Z",
  "ingested_at": "2025-01-01T00:00:00.010000Z",
  "label_is_synthetic": true,
  "features": {
    "account_id_hash": "260175160abe09d4984e8cdc918e7fe6c33cddda5ad4dc99f79fef2b1527625a",
    "device_id_hash": "fdab55499bb551f59b006bb3b75b750a02c8bd2e9eaeb11149c3199008c83830",
    "merchant_id": "merchant_0380",
    "amount_brl": "66.56",
    "location_region": "region_03",
    "channel": "mobile",
    "status": "completed"
  },
  "ground_truth": {
    "scenario_id": "normal",
    "is_suspicious": false
  }
}
```

## Campos do envelope

| Campo | Tipo | Regra |
|---|---|---|
| `schema_version` | texto | Deve ser `payment_event_v1` |
| `event_id` | texto | UUID v5 determinístico, em minúsculas |
| `event_time` | texto | Horário ISO 8601 em UTC (`Z` ou `+00:00`) |
| `ingested_at` | texto | Horário ISO 8601 em UTC; não pode ser anterior a `event_time` |
| `label_is_synthetic` | booleano | Deve ser `true` |
| `features` | objeto | Entradas de análise, sem rótulos |
| `ground_truth` | objeto | Rótulos do simulador, separados das `features` |

## `features`

| Campo | Regra |
|---|---|
| `account_id_hash` | SHA-256 em hexadecimal minúsculo (64 caracteres) |
| `device_id_hash` | SHA-256 em hexadecimal minúsculo (64 caracteres) |
| `merchant_id` | `merchant_NNNN` (quatro dígitos) |
| `amount_brl` | Texto decimal com duas casas, de `0.01` a `1000000.00` |
| `location_region` | `region_01` a `region_05` |
| `channel` | `mobile` ou `web` |
| `status` | `completed` ou `declined` |

O valor é um texto para evitar conversão para ponto flutuante. No Spark, ele vira `Decimal`.

## `ground_truth`

| Campo | Regra |
|---|---|
| `scenario_id` | `normal` ou `high_amount` |
| `is_suspicious` | Booleano; `false` para `normal` e `true` para `high_amount` |

O rótulo existe só porque os cenários são simulados. A regra de avaliação não o recebe como entrada
({doc}`../conceitos/avaliacao-regra`).

## Distribuição do gerador

| Cenário | Proporção | Valor |
|---|---:|---|
| `normal` | 95% | R$ 1,00 a R$ 2.000,00 |
| `high_amount` | 5% | R$ 10.000,00 a R$ 50.000,00 |

Os demais campos sorteiam comerciantes (`merchant_0001` a `merchant_0500`), 2.000 contas, os canais e as
regiões válidas. Cerca de 3% dos eventos têm `status` `declined`. A mesma seed e configuração recriam os mesmos
bytes e IDs. O manifesto do gerador registra `scenario_counts`; na referência, 5.008 `high_amount` e
94.992 `normal`.

Mudanças que quebram o contrato exigem uma nova versão do esquema.
