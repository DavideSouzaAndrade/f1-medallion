-- Ranking da ultima corrida que passou pelo streaming. Aba "Previsto x Real".
--
-- Positivo: o piloto andou mais lento que o previsto. Durante a corrida,
-- rodar de novo mostra o ranking mudando.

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
  p.equipe,
  COUNT(*)                                             AS voltas,
  ROUND(AVG(v.duracao_s - v.tempo_previsto_s), 2)      AS acima_do_previsto_s,
  ROUND(AVG(ABS(v.duracao_s - v.tempo_previsto_s)), 2) AS erro_medio_s
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada` AS v
JOIN ultima USING (replay_id)
LEFT JOIN `pdm-davi-2026.f1_silver.silver_pilotos` AS p
  USING (session_key, driver_number)
WHERE v.origem = 'stream'
  AND v.tempo_previsto_s IS NOT NULL
  AND v.duracao_s IS NOT NULL
GROUP BY p.sigla, p.equipe
ORDER BY acima_do_previsto_s DESC;
