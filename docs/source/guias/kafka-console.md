# Explorar o Kafka no Redpanda Console

Este guia mostra como abrir o Redpanda Console e ler as mensagens publicadas no tópico do lote. O Console é uma
interface web que consulta o broker; ele não substitui o serviço `kafka`.

## Abrir o Console

Use o mesmo projeto Compose da publicação. Na demo:

```bash
COMPOSE_PROJECT_NAME=pixguard-demo docker compose up -d --wait redpanda-console
```

O Compose aguarda o healthcheck do Kafka antes de iniciar a interface. Abra http://localhost:8080. A porta
fica publicada somente em `127.0.0.1`. Para mudar a porta, defina `PIXGUARD_KAFKA_CONSOLE_PORT`.

## Ler as mensagens do lote

1. Abra **Topics** e selecione `pixguard.payment_event_v1`.
2. Confira o resumo: cerca de 100.000 mensagens e retenção de um dia.
3. Abra a aba **Messages** e escolha a partição 0.

Cada mensagem tem como chave o `event_id` e como valor o evento JSON `payment_event_v1`. Os headers carregam
o lote de origem, o SHA-256 da fonte e o ordinal da linha. A imagem do tópico está em
{doc}`validar-resultados`.

## Testar com um tópico próprio

Para praticar sem tocar no tópico do lote, crie um tópico de demonstração e publique uma mensagem marcada como
sintética. Os comandos usam o projeto da demo, o mesmo do Console:

```bash
COMPOSE_PROJECT_NAME=pixguard-demo docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
  --create --if-not-exists --topic pixguard-console-demo --partitions 1 --replication-factor 1
printf '%s\n' '{"schema_version":"payment_event_v1","event_id":"demo-0001","label_is_synthetic":true,"message":"evento fictício de demonstração"}' \
  | COMPOSE_PROJECT_NAME=pixguard-demo docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
      --bootstrap-server kafka:9092 --topic pixguard-console-demo
```

No Console, atualize **Topics** e abra `pixguard-console-demo`. A mensagem simplificada não tem todos os campos
do contrato e não entra no fluxo do pipeline.
