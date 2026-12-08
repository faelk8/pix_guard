:html_theme.sidebar_secondary.remove:

.. title:: PixGuard AI — Documentação

.. raw:: html

   <section class="learning-hero" aria-labelledby="learning-title">
     <p class="learning-eyebrow">PIXGUARD AI · LABORATÓRIO DE ENGENHARIA DE DADOS</p>
     <h1 id="learning-title">Do Kafka ao dashboard, com pagamentos simulados.</h1>
     <p class="learning-intro">Gere eventos fictícios, transporte-os pelo Kafka, processe-os com Spark e avalie uma regra explicável. Tudo roda em containers, com um único comando.</p>
     <a class="learning-cta" href="#conteudo">Explorar a documentação <span aria-hidden="true">↗</span></a>
   </section>

O PixGuard AI gera 100.000 eventos de pagamento fictícios, publica o lote no Kafka e captura uma faixa de
offsets. O Spark processa o resultado em camadas Bronze, Silver e Gold e uma regra fixa é avaliada contra os
rótulos do simulador. Um painel mostra cada etapa a partir dos manifestos gravados no volume Docker.

.. warning::

   Todos os dados e rótulos são sintéticos. O projeto não processa pagamentos reais e não é um antifraude.
   Os limites completos estão em :doc:`conceitos/limites`.

Comece aqui
-----------

Com Docker e Docker Compose instalados, rode na raiz do repositório:

.. code-block:: bash

   make demo

O comando executa o fluxo completo em cerca de 4 minutos e sobe o painel em http://localhost:8501. Os
detalhes estão em :doc:`inicio-rapido`.

.. raw:: html

   <section class="learning-section" id="conteudo" aria-labelledby="conteudo-title">
     <div class="learning-section-heading"><div><p class="learning-eyebrow">ESCOLHA PELO SEU OBJETIVO</p><h2 id="conteudo-title">O que você quer fazer?</h2></div><p>Da primeira execução à referência.</p></div>
     <div class="learning-grid">
       <a class="learning-card" href="inicio-rapido.html"><span class="learning-symbol" aria-hidden="true">▶</span><h3>Início rápido</h3><p>Rode a demonstração completa e confira o resumo final.</p><span class="learning-card-link">Executar a demo <span aria-hidden="true">↗</span></span></a>
       <a class="learning-card" href="guias/index.html"><span class="learning-symbol" aria-hidden="true">✓</span><h3>Guias de tarefa</h3><p>Valide resultados, execute etapa por etapa e resolva problemas.</p><span class="learning-card-link">Abrir guias <span aria-hidden="true">↗</span></span></a>
       <a class="learning-card" href="conceitos/arquitetura.html"><span class="learning-symbol" aria-hidden="true">◇</span><h3>Arquitetura</h3><p>Veja como gerador, Kafka, Spark e painel se conectam.</p><span class="learning-card-link">Entender a arquitetura <span aria-hidden="true">↗</span></span></a>
       <a class="learning-card" href="conceitos/avaliacao-regra.html"><span class="learning-symbol" aria-hidden="true">≡</span><h3>Avaliação da regra</h3><p>Entenda a regra, a matriz de confusão e por que o resultado é 100%.</p><span class="learning-card-link">Ler o conceito <span aria-hidden="true">↗</span></span></a>
       <a class="learning-card" href="referencia/index.html"><span class="learning-symbol" aria-hidden="true">⌘</span><h3>Referência</h3><p>Consulte comandos, portas, contrato do evento e artefatos.</p><span class="learning-card-link">Consultar referência <span aria-hidden="true">↗</span></span></a>
       <a class="learning-card" href="conceitos/limites.html"><span class="learning-symbol" aria-hidden="true">!</span><h3>Limites do laboratório</h3><p>Saiba o que os resultados provam e o que não provam.</p><span class="learning-card-link">Ver limites <span aria-hidden="true">↗</span></span></a>
     </div>
   </section>

.. toctree::
   :hidden:
   :maxdepth: 2

   inicio-rapido
   guias/index
   conceitos/index
   referencia/index
