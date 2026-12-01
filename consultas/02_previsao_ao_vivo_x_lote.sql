-- O encontro dos dois fluxos: a previsao feita AO VIVO pela API e o valor
-- DEFINITIVO calculado pelo lote, lado a lado, na ultima corrida que passou.
--
-- Cruzam direto porque a chave e a mesma nos dois: corrida, piloto e volta.

WITH ultima AS (
  SELECT replay_id
  FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada`
  WHERE origem = 'stream'
  GROUP BY replay_id
  ORDER BY MAX(_ts_processamento) DESC
  LIMIT 1
)

SELECT
  p.sigla,
  v.lap_number,
  v.composto,
  v.tempo_previsto_s,
  v.duracao_s                                   AS real_ao_vivo_s,
  lote.duracao_s                                AS real_do_lote_s,
  ROUND(lote.duracao_s - v.tempo_previsto_s, 3) AS acima_do_previsto_s,
  v.modelo_versao
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada` AS v
JOIN ultima USING (replay_id)
JOIN `pdm-davi-2026.f1_silver.silver_voltas` AS lote
  USING (session_key, driver_number, lap_number)
LEFT JOIN `pdm-davi-2026.f1_silver.silver_pilotos` AS p
  USING (session_key, driver_number)
WHERE v.origem = 'stream'
  AND v.tempo_previsto_s IS NOT NULL
ORDER BY v.lap_number, p.sigla;
