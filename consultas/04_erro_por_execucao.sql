-- Erro do modelo em cada corrida que passou pelo streaming, separando as que
-- ele ja conhecia. O erro de uma corrida do treino e otimista.
--
-- 2026-09-11 e quando o modelo em producao foi treinado (MODELO_TREINADO_EM,
-- na API de BI). Muda junto com o modelo.

SELECT
  s.nome_evento,
  v.replay_id,
  IF(s.data_inicio_agendada > TIMESTAMP('2026-09-11 00:00:00+00'),
     'corrida nova', 'estava no treino')               AS para_o_modelo,
  COUNT(*)                                             AS voltas,
  ROUND(AVG(ABS(v.duracao_s - v.tempo_previsto_s)), 2) AS erro_medio_s,
  ROUND(AVG(v.duracao_s - v.tempo_previsto_s), 2)      AS acima_do_previsto_s
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada` AS v
JOIN `pdm-davi-2026.f1_silver.silver_sessoes` AS s USING (session_key)
WHERE v.origem = 'stream'
  AND v.tempo_previsto_s IS NOT NULL
  AND v.duracao_s IS NOT NULL
GROUP BY s.nome_evento, v.replay_id, para_o_modelo
ORDER BY MAX(v._ts_processamento) DESC;
