-- O que o Dataflow recusou, com o motivo e um exemplo da mensagem. Uma
-- mensagem ruim vem parar aqui em vez de derrubar o pipeline.

SELECT
  motivo,
  COUNT(*)                                                                AS mensagens,
  MAX(_ts_processamento)                                                  AS ultima,
  SUBSTR(ARRAY_AGG(evento_bruto ORDER BY _ts_processamento DESC LIMIT 1)[OFFSET(0)], 1, 160) AS exemplo
FROM `pdm-davi-2026.f1_stream.voltas_dlq`
GROUP BY motivo
ORDER BY mensagens DESC;
