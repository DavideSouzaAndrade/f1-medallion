-- O lote e o streaming no mesmo lugar. Aba "Saude do pipeline".
--
-- A view nao guarda dado: enquanto o Dataflow grava, rodar de novo mostra o
-- lado do stream crescendo.

SELECT
  origem,
  COUNT(*)                     AS voltas,
  COUNT(DISTINCT session_key)  AS sessoes,
  COUNTIF(tempo_previsto_s IS NOT NULL) AS com_previsao,
  MAX(_ts_processamento)       AS ultimo_processamento
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada`
GROUP BY origem
ORDER BY origem;
