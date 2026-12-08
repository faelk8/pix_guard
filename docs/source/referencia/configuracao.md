# Configuração e portas

Esta página lista as variáveis de ambiente, as portas e os limites dos serviços. Para alterar os valores, copie
`.env.example` para `.env` na raiz. O Git ignora o `.env`; não guarde credenciais nele.

## Variáveis

| Variável | Padrão | Efeito |
|---|---|---|
| `PIXGUARD_DATA_DIR` | `/data/pixguard` | Diretório de dados no container |
| `PIXGUARD_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Endereço do broker na rede do Compose |
| `PIXGUARD_KAFKA_TOPIC` | `pixguard.payment_event_v1` | Tópico do lote |
| `PIXGUARD_EVENT_COUNT` | `100000` | Quantidade padrão de eventos gerados |
| `PIXGUARD_SEED` | `42` | Seed padrão do gerador |
| `PIXGUARD_DASHBOARD_PORT` | `8501` | Porta local do painel |
| `PIXGUARD_KAFKA_CONSOLE_PORT` | `8080` | Porta local do Redpanda Console |
| `PIXGUARD_DEMO_PROJECT` | `pixguard-demo` | Projeto Compose usado por `make demo` e `make demo-down` |
| `COMPOSE_PROJECT_NAME` | `pixguard` | Projeto Compose dos demais comandos |

## Portas

| Serviço | Porta | Publicação |
|---|---:|---|
| Painel | 8501 | `127.0.0.1` |
| Redpanda Console | 8080 | `127.0.0.1` |
| Kafka | 9092 | Somente na rede interna do Compose |

## Serviços e limites

| Serviço | Imagem | Memória | CPUs |
|---|---|---:|---:|
| `kafka` | `apache/kafka:4.4.0` | 1 GiB | 1 |
| `redpanda-console` | `redpandadata/console:v3.14.0` | 512 MiB | 1 |
| `app` e `dashboard` | `pixguard-ai:local` | 512 MiB | 1 |
| `pipeline` | `pixguard-spark:local` | 4 GiB | 2 |

## Tópico Kafka

O serviço `kafka-topic-init` cria o tópico e verifica a topologia: uma partição, replicação 1, política
`delete` e retenção de 24 h (`retention.ms` 86400000). O broker não cria tópicos automaticamente.

## Volumes

| Volume | Montagem | Usado por |
|---|---|---|
| `pixguard_data` | `/data/pixguard` | `app`, `pipeline`, `dashboard` |
| `kafka_data` | `/var/lib/kafka/data` | `kafka` |

Os containers `app` e `pipeline` executam com o UID 10001. O prefixo do nome do volume é o do projeto Compose,
como em `pixguard-demo_pixguard_data`.
