# Início rápido

Esta página leva você da instalação ao fluxo completo funcionando, com um único comando.

## Pré-requisitos

* Docker Engine e Docker Compose com suporte a perfis e a `up --wait`.
* Terminal Bash na raiz do repositório.
* Espaço em disco para o broker Kafka, a captura, duas cópias da entrada e as camadas Spark. O serviço Spark
  usa até 4 GiB de memória e duas CPUs.

## Executar a demonstração

```bash
make demo
```

O alvo chama `scripts/demo.sh`, que executa nove etapas numeradas em containers:

1. zera o projeto Compose `pixguard-demo`;
2. constrói as imagens;
3. sobe o Kafka e cria o tópico;
4. gera 100.000 eventos com a seed 42;
5. publica o lote no Kafka;
6. captura os offsets de 0 a 99.999 e exporta o snapshot;
7. processa no Spark o snapshot do Kafka e o JSONL original;
8. avalia a regra duas vezes e compara as avaliações;
9. sobe o painel.

O script para na primeira etapa que falhar. Cada execução recria os volumes do projeto `pixguard-demo` e não
toca em outros projetos Compose.

## Resumo esperado

No fim, o script lê os manifestos e imprime o resumo. A execução de referência levou cerca de 4 minutos.

```{figure} _static/images/demo-resumo-terminal.png
:target: _static/images/demo-resumo-terminal.png
:alt: Resumo do make demo: publicação com 100.000 confirmados, captura com 100.000 registros, snapshot com 100.000 exportados, Kafka e offline com Bronze 100.000, Silver 100.000, quarentena 0 e Gold 3.269, regra com TP 5.008, FP 0, FN 0 e TN 94.992.
:width: 100%

Resumo final impresso pelo `make demo`.
```

Se as contagens dos caminhos Kafka e offline divergirem, o script termina com erro e não imprime
`Demonstração concluída`. Para conferir cada resultado em detalhe, siga o guia
{doc}`guias/validar-resultados`.

## Abrir o painel e o Console

| Interface | Endereço | Como subir |
|---|---|---|
| Painel | http://localhost:8501 | Já sobe no fim da demo |
| Redpanda Console | http://localhost:8080 | `COMPOSE_PROJECT_NAME=pixguard-demo docker compose up -d --wait redpanda-console` |

Os dois endereços ficam publicados somente em `127.0.0.1`. O Console precisa usar o mesmo projeto Compose da
demo para enxergar o broker dela.

## Encerrar

```bash
make demo-down
```

O comando remove containers, rede e volumes somente do projeto da demo. Os dados gerados são apagados.

## Variáveis

| Variável | Efeito | Exemplo |
|---|---|---|
| `PIXGUARD_DASHBOARD_PORT` | Porta local do painel (padrão 8501) | `PIXGUARD_DASHBOARD_PORT=8502 make demo` |
| `PIXGUARD_DEMO_PROJECT` | Nome do projeto Compose da demo (padrão `pixguard-demo`) | `PIXGUARD_DEMO_PROJECT=minha-demo make demo` |

`PIXGUARD_DEMO_PROJECT` vale para `make demo` e `make demo-down`. Use o mesmo valor nos dois comandos. As
demais variáveis estão em {doc}`referencia/configuracao`.

## Próximos passos

* Conferir os resultados: {doc}`guias/validar-resultados`.
* Executar cada etapa manualmente: {doc}`guias/etapa-por-etapa`.
* Entender o que a demo prova: {doc}`conceitos/limites`.
