# Arquitetura

Esta página mostra os componentes do PixGuard AI e o caminho dos dados entre eles. Cada componente tem um
diagrama próprio na página que o detalha.

## Visão geral

```{mermaid}
flowchart TB
  GEN[Gerador] --> JSONL[events.jsonl]
  JSONL --> PUB[Publicador]
  PUB --> KAFKA[Kafka]
  KAFKA --> CAP[Captura]
  CAP --> SNAP[Snapshot JSONL]
  SNAP --> SPARK[Spark SDP]
  JSONL -->|caminho offline| SPARK
  SPARK --> CAMADAS[Bronze, Silver, Gold]
  CAMADAS --> REGRA[Regra e avaliação]
  CAMADAS --> PAINEL[Painel]
  REGRA --> PAINEL
```

O Spark não consome o Kafka diretamente. Ele recebe sempre um arquivo finito: o JSONL original ou o snapshot
exportado da captura. A demo processa os dois e confere se as contagens coincidem.

## Componentes

| Componente | Função | Detalhes |
|---|---|---|
| Gerador (`pixguard generate`) | Cria eventos `payment_event_v1` determinísticos em JSONL | {doc}`../referencia/contrato-evento` |
| Publicador, captura e exportador | Levam o lote ao Kafka e trazem uma faixa de offsets de volta como snapshot | {doc}`transporte-kafka` |
| Spark Declarative Pipelines | Materializa Bronze, Silver, Gold e quarentena em Parquet | {doc}`pipeline-spark` |
| Regra e avaliação | Aplica `amount_threshold_v1` à Silver e mede contra os rótulos do simulador | {doc}`avaliacao-regra` |
| Painel (Streamlit) | Exibe manifestos e resumos gravados no volume | {doc}`../guias/validar-resultados` |
| Redpanda Console | Inspeciona tópicos e mensagens do broker | {doc}`../guias/kafka-console` |

## Serviços e volumes

O `docker-compose.yml` define os serviços abaixo. Todo código, Spark, painel e teste roda neles.

| Serviço | Papel | Observação |
|---|---|---|
| `kafka` | Broker Kafka 4.4.0 em modo KRaft, nó único | Uma partição, replicação 1, retenção de 24 h |
| `kafka-topic-init` | Cria o tópico e verifica a topologia | Executa e termina |
| `app` | Gerador, publicador, captura e exportador | Imagem `pixguard-ai:local` |
| `pipeline` | Spark SDP e análise | Perfil `pipeline`; sem rede; até 4 GiB e 2 CPUs |
| `dashboard` | Painel Streamlit | Porta 8501, somente em `127.0.0.1` |
| `redpanda-console` | Interface do Kafka | Porta 8080, somente em `127.0.0.1` |
| `docs` | Build deste portal | Perfil `docs` |

Dois volumes nomeados guardam o estado: `pixguard_data`, compartilhado por `app`, `pipeline` e `dashboard`,
e `kafka_data`, do broker. Os caminhos dentro de `pixguard_data` estão em
{doc}`../referencia/artefatos`.

(historico-fases)=
## Histórico das fases

O projeto foi construído em cinco fases, e três delas aparecem no nome de blocos do painel:

| Fase | Entrega | Onde aparece |
|---|---|---|
| 1 | Gerador, contrato, painel inicial e Console | Bloco "Estado da geração" |
| 2 | Publicação, captura e exportação Kafka | "Transporte Kafka — FASE 2" |
| 3 | Processamento Spark em Bronze, Silver e Gold | "Processamento offline — FASE 3" |
| 4 | Regra fixa e avaliação | "Avaliação da regra — FASE 4" |
| 5 | Integração ponta a ponta e `make demo` | Fluxo completo |

O portal não usa essa divisão. Todas as fases estão implementadas e o fluxo inteiro roda com `make demo`.
