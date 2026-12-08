# Comandos

Esta página lista os alvos do Makefile e as CLIs do projeto. Execute tudo na raiz do repositório. Os processos
da aplicação rodam em containers; o host só chama o Docker Compose.

## Makefile

| Alvo | Efeito |
|---|---|
| `make demo` | Zera o projeto Compose da demo, roda o fluxo completo e sobe o painel (`scripts/demo.sh`) |
| `make demo-down` | Remove containers, rede e volumes somente do projeto da demo |
| `make build` | `docker compose build` |
| `make up` | `docker compose up -d --wait` |
| `make down` | `docker compose down` |
| `make config` | Valida o Compose (`docker compose config --quiet`) |
| `make test` | Roda `pytest` no container `app` |
| `make storage-check` | Executa `pixguard check-storage` |
| `make docs-build` | Compila este portal com Sphinx, com warnings tratados como erros |

## CLI `pixguard`

Executada no serviço `app`: `docker compose run --rm --no-deps app pixguard <comando>`.

| Comando | Opções | Função |
|---|---|---|
| `generate` | `--seed` (42), `--count` (100000), `--output` (`/data/pixguard/events.jsonl`) | Gera eventos sintéticos em JSONL e o manifesto de progresso |
| `publish` | `--input`, `--batch-id` (obrigatório), `--output-root`, `--timeout` (60 s) | Publica o JSONL no tópico Kafka |
| `capture` | `--capture-id` (obrigatório), `--topic`, `--partition` (0), `--start` (obrigatório), `--end`, `--output-root` | Captura a faixa de offsets `[start, end)` |
| `export-capture` | `--capture-id`, `--snapshot-id` (ambos obrigatórios), `--output-root` | Exporta a captura concluída como snapshot JSONL |
| `check-storage` | — | Verifica leitura e escrita em `/data/pixguard` |
| `dashboard` | — | Inicia o painel Streamlit |
| `idle` | — | Mantém o container ativo; é o comando do serviço `app` |

Para lotes grandes, use `--timeout 1800` em `publish`, como faz a demo.

## CLI `pixguard-pipeline`

Executada no serviço `pipeline`, do perfil `pipeline`:
`docker compose --profile pipeline run --rm --no-deps pipeline pixguard-pipeline <comando>`.

| Comando | Opções | Função |
|---|---|---|
| `dry-run` | `--input` (`/data/pixguard/events.jsonl`) | Valida o grafo SDP sem materializar as camadas |
| `process` | `--input`, `--run-id` (UUID se omitido) | Executa o `dry-run` e materializa Bronze, Silver, Gold e quarentena |

## CLI `pixguard-analysis`

Executada no mesmo serviço `pipeline`.

| Comando | Opções | Função |
|---|---|---|
| `evaluate` | `--source-run-id`, `--analysis-run-id` (ambos obrigatórios) | Avalia a regra sobre a Silver de um run concluído |
| `compare` | `--left`, `--right` (obrigatórios) | Compara duas análises e retorna `equivalent` |

## Testes e portal

| Tarefa | Comando |
|---|---|
| Testes da aplicação | `docker compose run --rm --no-deps app pytest` |
| Testes do pipeline | `docker compose --profile pipeline run --rm --no-deps pipeline pytest tests/integration/pipeline tests/unit/test_pipeline_contract.py -q` |
| Testes da análise | `docker compose --profile pipeline run --rm --no-deps pipeline pytest -q tests/integration/analysis` |
| Portal | `make docs-build` |

Os testes da aplicação usam um broker Kafka local: suba `docker compose up -d --wait kafka` antes e use um
projeto Compose separado da demo.

## Operação

| Tarefa | Comando |
|---|---|
| Ver os containers | `docker compose ps` |
| Ver logs | `docker compose logs --tail=100 kafka app dashboard redpanda-console` |
| Encerrar e preservar volumes | `docker compose down` |
| Encerrar e apagar volumes | `docker compose down -v` |

`docker compose down -v` apaga `pixguard_data` e `kafka_data`: confira o projeto com `docker compose ls -a`
antes.
