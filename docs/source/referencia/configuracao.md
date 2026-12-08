# Configuração e portas

Esta página lista as variáveis de ambiente, as portas e os limites dos serviços.

Há dois jeitos de mudar um valor, e eles não se misturam:

- **No `make demo` e no `make demo-down`:** defina a variável no shell, na mesma linha do comando, como em
  `PIXGUARD_DASHBOARD_PORT=8502 make demo`. O script da demo fixa o projeto, o tópico, o broker, a seed e a
  quantidade de eventos, e só aceita mudar a porta do painel e o nome do projeto. O `.env` não altera a demo.
- **Nos comandos `docker compose` manuais:** copie `.env.example` para `.env` na raiz. O Compose lê o arquivo e
  aplica as variáveis marcadas como "`.env` ou shell" na tabela. O Git ignora o `.env`; não guarde credenciais
  nele.

## Variáveis

| Variável | Padrão | Onde definir | Efeito |
|---|---|---|---|
| `PIXGUARD_DATA_DIR` | `/data/pixguard` | Fixo no `docker-compose.yml` | Diretório de dados no container; o `.env` não o altera |
| `PIXGUARD_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | `.env` ou shell (fixo na demo) | Endereço do broker na rede do Compose |
| `PIXGUARD_KAFKA_TOPIC` | `pixguard.payment_event_v1` | `.env` ou shell (fixo na demo) | Tópico do lote |
| `PIXGUARD_EVENT_COUNT` | `100000` | `.env` ou shell (a demo usa sempre 100.000) | Quantidade padrão de eventos gerados |
| `PIXGUARD_SEED` | `42` | `.env` ou shell (a demo usa sempre 42) | Seed padrão do gerador |
| `PIXGUARD_DASHBOARD_PORT` | `8501` | Shell no `make demo`; `.env` ou shell nos comandos manuais | Porta local do painel |
| `PIXGUARD_KAFKA_CONSOLE_PORT` | `8080` | `.env` ou shell | Porta local do Redpanda Console |
| `PIXGUARD_DEMO_PROJECT` | `pixguard-demo` | Somente shell | Projeto Compose usado por `make demo` e `make demo-down` |
| `COMPOSE_PROJECT_NAME` | `pixguard` | `.env` ou shell (a demo usa `PIXGUARD_DEMO_PROJECT`) | Projeto Compose dos demais comandos |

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
