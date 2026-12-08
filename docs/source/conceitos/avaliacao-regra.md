# Avaliação da regra

Esta página explica a regra fixa, a separação entre previsão e rótulo, as nove etapas da avaliação, a matriz de
confusão, as métricas e por que o resultado da referência é 100%. Para executar e inspecionar, veja
{doc}`../guias/inspecionar-regra`.

## A regra

A regra `amount_threshold_v1`, versão `1.0.0`, sinaliza um evento quando `amount_decimal >= R$ 10.000,00`.

| Condição | Decisão | Motivo |
|---|---|---|
| Valor menor que R$ 10.000,00 | Não sinalizar | `AMOUNT_BELOW_THRESHOLD` |
| Valor igual ou maior que R$ 10.000,00 | Sinalizar | `AMOUNT_AT_OR_ABOVE_THRESHOLD` |

O `score_cents` é o valor em centavos inteiros (R$ 10.000,00 vale 1.000.000). Ele ordena os valores e **não** é
uma probabilidade.

## Previsão separada do rótulo

O rótulo `ground_truth.is_suspicious` diz como o simulador classificou o evento. Se ele entrasse na regra, a
métrica pareceria excelente sem que nada fosse calculado. Esse erro se chama vazamento do alvo.

Para evitá-lo, o scorer recebe apenas `event_id` e `amount_decimal`. O sistema grava as previsões sem o
rótulo e só depois as junta à resposta, por `event_id`, em uma junção 1:1.

```{mermaid}
flowchart TB
  S[Silver] --> F[event_id e amount_decimal]
  F --> R[Regra fixa]
  R --> P[Previsões persistidas]
  P --> J[Junção 1:1 por event_id]
  G[is_suspicious] --> J
  J --> M[Matriz e métricas]
```

## Passo a passo

`pixguard-analysis evaluate` executa as etapas abaixo. Qualquer verificação que falhe interrompe o processo, e
nenhuma análise é publicada como concluída.

1. **Congelar a origem.** Copia o manifesto da Silver para `analysis-runs/<analysis_run_id>/`, calcula o SHA-256
   dos arquivos Silver, confere a contagem e exige que todas as linhas sejam sintéticas.
2. **Projetar só a entrada permitida.** O scorer recebe `event_id` e `amount_decimal`.
3. **Validar chaves e valores.** `event_id` deve ser texto único, não nulo e não vazio. `amount_decimal` deve ter
   exatamente duas casas decimais e respeitar o contrato.
4. **Decidir e explicar.** O valor vira centavos. A partir de 1.000.000 centavos, a decisão é alerta.
5. **Persistir as previsões antes do rótulo.** Grava `predictions/` em Parquet, sem sobrescrever, relê o arquivo e
   confere a contagem. A coluna do rótulo não existe nele.
6. **Juntar com a resposta.** Une previsões e `is_suspicious` por `event_id`. Evento faltando ou sobrando falha a
   análise. O resultado vai para `evaluation/`, com a célula (`TP`, `FP`, `FN` ou `TN`) de cada evento.
7. **Calcular matriz e métricas.** A soma `TP + FP + FN + TN` deve ser igual ao total da Silver.
8. **Conferir a origem de novo e publicar.** Se os hashes da Silver mudaram durante a execução, a análise falha.
   Caso contrário, grava métricas, resumo e o manifesto `completed`.
9. **Provar a reprodutibilidade.** Uma segunda avaliação da mesma Silver, seguida de `pixguard-analysis compare`,
   compara os Parquet completos nos dois sentidos e os JSON de métricas e configuração. Qualquer diferença é
   erro. O `make demo` faz essa repetição.

## Matriz de confusão

"Positivo" significa `is_suspicious=true` no simulador. "Alerta" significa que a regra sinalizou o evento.

| | Simulador positivo | Simulador negativo |
|---|---:|---:|
| Regra sinalizou | verdadeiro positivo (TP) | falso positivo (FP) |
| Regra não sinalizou | falso negativo (FN) | verdadeiro negativo (TN) |

## Métricas

| Métrica | Pergunta | Fórmula |
|---|---|---|
| Precision | Dos eventos sinalizados, quantos são positivos do simulador? | `TP / (TP + FP)` |
| Recall | Dos positivos do simulador, quantos foram sinalizados? | `TP / (TP + FN)` |
| F1 | Equilíbrio entre precision e recall | `2 × TP / (2 × TP + FP + FN)` |
| FPR | Dos negativos, quantos foram sinalizados por engano? | `FP / (FP + TN)` |
| Prevalência | Fração de positivos no conjunto | `(TP + FN) / N` |
| Taxa de alertas | Fração de eventos sinalizados | `(TP + FP) / N` |
| Accuracy | Fração total de acertos | `(TP + TN) / N` |
| PR-AUC | Área sob a curva precision-recall, calculada sobre o `score_cents` | Spark `BinaryClassificationEvaluator`, `areaUnderPR` |

A avaliação compara a regra com a baseline **sempre negativo**, que nunca alerta. Com poucos positivos, ela tem
accuracy alta e perde todos os positivos. Quando uma fórmula não tem denominador, o resultado aparece como
indefinido (`null`) com uma razão, como `no_alerts` para precision sem alertas. Indefinido não significa zero
nem sucesso.

## Por que o resultado é 100%

| Medida | Regra | Baseline sempre negativo |
|---|---:|---:|
| TP / FP / FN / TN | 5.008 / 0 / 0 / 94.992 | 0 / 0 / 5.008 / 94.992 |
| Precision | 1,0 | indefinida (`no_alerts`) |
| Recall | 1,0 | 0,0 |
| F1 | 1,0 | 0,0 |
| FPR | 0,0 | 0,0 |
| Accuracy | 1,0 | 0,94992 |
| Prevalência e taxa de alertas | 5,008% | 5,008% e 0% |

O gerador sorteia 5% de eventos suspeitos. Os normais recebem valores entre R$ 1,00 e R$ 2.000,00 e os
suspeitos, entre R$ 10.000,00 e R$ 50.000,00. A regra observa justamente essa separação. Na referência, o
menor alerta é R$ 10.008,27 e o maior valor sem alerta é R$ 2.000,00: nenhum valor cai entre as faixas. Por
isso a regra reproduz o simulador sem erros. Isso mede conformidade com o gerador, não capacidade de detectar
fraude.

## Registro dos resultados

Os artefatos de cada análise ficam em `analysis-runs/<analysis_run_id>/`, descritos em
{doc}`../referencia/artefatos`. O manifesto não traz checksum histórico do Parquet Silver. A avaliação congela o
SHA-256 dos arquivos no início e confere no fim, o que protege contra mudanças durante a execução, mas não prova
que a Silver não mudou antes. A decisão sobre a regra está na
{download}`ADR 0005 <../../adr/0005-fase4-analysis-baseline.md>`. O alcance dos resultados está em
{doc}`limites`.
