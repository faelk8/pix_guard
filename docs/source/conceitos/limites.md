# Limites do laboratório

Esta página reúne, em um só lugar, o que os resultados do PixGuard AI provam e o que não provam. As demais
páginas apontam para cá em vez de repetir esses limites.

## Dados e rótulos

* Todos os eventos e rótulos são sintéticos. O gerador usa uma seed e produz os mesmos eventos a cada execução.
* Os rótulos descrevem apenas as regras do simulador. Eles não indicam fraude real.
* Os números de referência (100.000 eventos, 3.269 grupos Gold, R$ 245.449.133,57) descrevem o lote da seed 42.
  Outra seed ou outro volume dá outros valores.

## Avaliação da regra

* A regra observa justamente as faixas de valor que o gerador associa aos rótulos. As métricas perfeitas medem a
  conformidade com o simulador, não a capacidade de detectar fraude. Veja {doc}`avaliacao-regra`.
* Não há teste cego, treinamento, ajuste de limiar nem validação com transações reais. Repetir a avaliação
  comprova reprodução, não generalização.
* Nenhum modelo de aprendizado de máquina foi criado.
* A Silver não tem checksum histórico. A avaliação protege contra mudanças durante a execução, mas não prova que
  a Silver estava intacta antes dela.

## Transporte e processamento

* O Spark processa arquivos finitos em lote. O projeto não tem processamento contínuo (streaming) no Spark.
* O Kafka local tem um nó, uma partição, replicação 1 e retenção de 24 h, sem autenticação nem TLS. Não há alta
  disponibilidade.
* A garantia buscada é *at-least-once* com deduplicação. Não existe semântica *exactly-once* de ponta a ponta nem
  transação entre Kafka e sistema de arquivos. A idempotência do produtor vale dentro de uma sessão e não evita
  duplicatas ao republicar com outro `--batch-id`.
* O aceite de recuperação cobre falhas controladas de armazenamento e commit, offset expirado e broker
  indisponível. Ele não simula desligamento abrupto da máquina nem corrupção externa dos arquivos.
* Não há deduplicação global entre snapshots diferentes. Não some o Gold de snapshots com faixas sobrepostas.
* Runs e análises ficam no volume e não são removidos automaticamente.

## Segurança local

Painel e Console ficam publicados somente em `127.0.0.1`. O ambiente é de demonstração local e não deve ser
exposto a uma rede.
