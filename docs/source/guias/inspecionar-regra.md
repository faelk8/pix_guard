# Inspecionar a avaliação da regra

Este guia mostra como ler a análise gravada no volume e ver, evento a evento, como a regra decidiu. A teoria
está em {doc}`../conceitos/avaliacao-regra`.

## Comando

Depois de um `make demo`, o comando lê a análise `demo-analysis-001` e imprime:

* a regra e a coluna de entrada;
* a matriz de confusão;
* a reconciliação;
* se o rótulo aparece nas previsões;
* os menores valores que geraram alerta e os maiores que não geraram.

```bash
COMPOSE_PROJECT_NAME=pixguard-demo docker compose --profile pipeline run --rm --no-deps -T pipeline python - <<'PY'
import json
from pyspark.sql import SparkSession, functions as F
spark = SparkSession.builder.master("local[1]").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
run = "/data/pixguard/analysis-runs/demo-analysis-001"
m = json.load(open(f"{run}/manifest.json"))
print("Regra:", m["rule"]["rule_id"], m["rule"]["operator"], "R$", m["rule"]["threshold_brl"], "| entrada:", m["rule"]["feature_columns"])
print("Matriz:", {k: m["counts"][k] for k in ("TP", "FP", "FN", "TN")})
print("Reconciliação:", m["reconciliation"]["formula"], "->", m["reconciliation"]["passed"])
pred = spark.read.parquet(f"{run}/predictions")
print("Rótulo nas previsões?", "is_suspicious" in pred.columns)
cols = ["amount_brl", "score_cents", "predicted_suspicious", "reason_code", "is_suspicious", "cell"]
ev = spark.read.parquet(f"{run}/evaluation")
print("\nMenores valores que geraram alerta:")
ev.filter("predicted_suspicious").orderBy("score_cents").select(cols).show(3, truncate=False)
print("Maiores valores sem alerta:")
ev.filter("NOT predicted_suspicious").orderBy(F.desc("score_cents")).select(cols).show(3, truncate=False)
spark.stop()
PY
```

## Saída esperada

```{figure} ../_static/images/demo-regra-terminal.png
:target: ../_static/images/demo-regra-terminal.png
:alt: Saída do comando de inspeção: regra amount_threshold_v1 com entrada amount_decimal, matriz TP 5.008, FP 0, FN 0 e TN 94.992, reconciliação aprovada, previsões sem o rótulo, menor alerta em R$ 10.008,27 e maior valor sem alerta em R$ 2.000,00.
:width: 100%

Saída real de uma execução do `make demo`.
```

Como ler a saída:

* **`Rótulo nas previsões? False`:** a regra decidiu sem acesso à resposta.
* **`Reconciliação ... True`:** Silver, previsões e avaliação têm o mesmo número de eventos.
* **Fronteiras:** o menor valor com alerta é R$ 10.008,27 e o maior sem alerta é R$ 2.000,00. Nenhum valor cai
  entre as faixas do gerador, o que explica as métricas perfeitas.

O mesmo resultado aparece no bloco **Avaliação da regra — FASE 4** do painel, descrito em
{doc}`validar-resultados`.

## Avaliar outra Silver

Para avaliar um run Spark que você mesmo criou, troque `run` pelo caminho da sua análise, em
`/data/pixguard/analysis-runs/<analysis_run_id>`, e use o projeto Compose onde ela foi gerada. Para criar a
análise, use `pixguard-analysis evaluate` conforme {doc}`etapa-por-etapa`.
