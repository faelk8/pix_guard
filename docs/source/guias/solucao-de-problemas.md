# Solução de problemas

Esta página lista os erros mais comuns ao executar a demo ou os comandos individuais, com a causa e a correção.

## Porta ocupada

**Sintoma:** o Docker recusa subir o painel ou o Console porque a porta 8501 ou 8080 já está em uso.

**Correção:** escolha outra porta local.

```bash
PIXGUARD_DASHBOARD_PORT=8502 make demo
```

No `make demo`, a porta do painel vale só quando definida no shell, como acima; o `.env` não altera a demo.
Para o Console, defina `PIXGUARD_KAFKA_CONSOLE_PORT` no shell ou no `.env` antes de subir o serviço com
`docker compose`. As variáveis e onde cada uma vale estão em {doc}`../referencia/configuracao`.

## Projeto Compose reaproveitado com IDs já usados

**Sintoma:** `publish`, `capture`, `export-capture`, `process` ou `evaluate` falham em um projeto onde os mesmos
IDs já existem. Exemplos de mensagens:

* `Pipeline failed: run_id already exists; choose a new identifier`
* `Analysis failed: [Errno 17] File exists: '/data/pixguard/analysis-runs/<id>'`
* `Publication failed (FileExistsError); inspect its manifest.`

**Causa:** IDs de lote, captura, snapshot, run e análise são imutáveis. O sistema recusa um ID usado em vez de
sobrescrever os resultados.

**Correção:**

* Na demo, rode `make demo` de novo: ele zera o projeto e recria os volumes.
* No passo a passo, use um novo `COMPOSE_PROJECT_NAME`, ou novos valores para cada ID.
* Não republique o lote no mesmo projeto com outro `--batch-id`: o tópico recebe mais 100.000 posições e a faixa
  de offsets `0` a `99.999` deixa de representar o lote inteiro. Para ler a faixa de novo, faça uma nova
  captura com novos IDs.

## All predefined address pools have been fully subnetted

**Sintoma:** o Docker falha ao criar a rede do projeto com `all predefined address pools have been fully
subnetted`.

**Causa:** o Docker esgotou os pools de endereços para redes, normalmente por causa de redes de projetos
antigos que ficaram sem uso.

**Correção:** remova as redes sem uso e rode o comando de novo.

```bash
docker network prune
```

O comando remove todas as redes que nenhum container usa, inclusive as de outros projetos. Confira a lista
antes de confirmar.

## O Console não encontra o broker

Confira se o Console usa o mesmo projeto Compose do Kafka:

```bash
docker compose ps
docker compose logs kafka redpanda-console
```

Os containers conversam pelo nome de serviço `kafka:9092`.

## Painel sem resultados

O painel lê manifestos com status `completed` no volume do projeto Compose em execução. Confira o projeto
(`docker compose ls -a`), os IDs usados e o status dos manifestos. Um bloco sem dados informa a ausência em vez
de exibir zeros. O healthcheck HTTP `ok` indica que o painel está de pé, não que os dados estão corretos.

## Falta de espaço ou de permissão no volume

```bash
docker compose run --rm --no-deps app pixguard check-storage
docker compose run --rm --no-deps app df -h /data/pixguard
```

As imagens `app` e `pipeline` executam com o UID 10001.

## Publicação ou captura interrompida

* **Publicação:** inspecione `publications/<batch-id>/manifest.json` (`confirmed`, `uncertain`, `not_sent`).
  Para repetir, use um projeto com volumes novos.
* **Captura:** repita o comando com o mesmo ID, tópico, partição e faixa. A captura retoma da posição durável.
  Se a retenção do broker já apagou os offsets necessários, preserve os manifestos e refaça o fluxo em volumes
  novos.
* **Exportação:** inspecione o manifesto da captura e o checksum do segmento. Depois de corrigir a causa, use um
  novo ID de snapshot.
