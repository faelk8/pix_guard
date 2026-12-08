Decisões de arquitetura
=======================

Esta página lista as decisões registradas como ADRs (registros de decisão arquitetural) em ``docs/adr``. Cada
ADR descreve contexto, alternativas, decisão e consequências. O nome segue o formato ``NNNN-descricao-breve.md``.

.. list-table::
   :header-rows: 1
   :widths: 10 50 40

   * - ADR
     - Decisão
     - Tema
   * - 0001
     - :download:`Armazenamento em volume Docker <../../adr/0001-armazenamento-em-volume-docker.md>`
     - Volume nomeado compartilhado
   * - 0002
     - :download:`Execução em containers <../../adr/0002-execucao-em-containers.md>`
     - Todo código roda no Compose
   * - 0003
     - :download:`Dados sintéticos reproduzíveis <../../adr/0003-dados-sinteticos-reproduziveis.md>`
     - Seed, contrato e rótulos
   * - 0004
     - :download:`Execuções Spark SDP por run_id <../../adr/0004-spark-sdp-local-runs.md>`
     - Isolamento por run e quarentena de conflitos
   * - 0005
     - :download:`Baseline explicável e avaliação sintética <../../adr/0005-fase4-analysis-baseline.md>`
     - Regra fixa e métricas
   * - 0006
     - :download:`Transporte Kafka com captura durável <../../adr/0006-fase2-kafka-streaming.md>`
     - Publicação, captura e snapshot
   * - 0007
     - :download:`Cliente Python para Kafka <../../adr/0007-cliente-kafka-python.md>`
     - ``confluent-kafka``

Para entender o resultado de cada decisão, leia a ADR junto com a página de conceito correspondente:
:doc:`transporte-kafka`, :doc:`pipeline-spark` e :doc:`avaliacao-regra`.
