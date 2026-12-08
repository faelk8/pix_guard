Conceitos
=========

Estas páginas explicam como o PixGuard AI funciona e por que foi construído assim. Para executar tarefas, use os
:doc:`../guias/index`.

.. list-table::
   :header-rows: 1
   :widths: 35 65

   * - Página
     - Responde
   * - :doc:`arquitetura`
     - Quais são os componentes e como os dados fluem entre eles?
   * - :doc:`transporte-kafka`
     - Como o lote vai ao Kafka e volta como arquivo finito?
   * - :doc:`pipeline-spark`
     - O que são Bronze, Silver, Gold e quarentena, e onde ficam?
   * - :doc:`avaliacao-regra`
     - Como a regra decide, como é avaliada e por que o resultado é 100%?
   * - :doc:`limites`
     - O que os resultados provam e o que não provam?
   * - :doc:`decisoes`
     - Quais decisões de arquitetura estão registradas?

.. toctree::
   :hidden:
   :maxdepth: 1

   arquitetura
   transporte-kafka
   pipeline-spark
   avaliacao-regra
   limites
   decisoes
