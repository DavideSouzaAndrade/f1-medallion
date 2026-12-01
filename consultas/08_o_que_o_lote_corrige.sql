-- Por que existe um lote alem do streaming: voltas em que o dado definitivo
-- difere do que se sabia ao vivo. A entrada no box e o caso tipico: so a
-- corrida inteira mostra que aquela volta terminou no box.

SELECT
  s.nome_evento,
  v.replay_id,
  COUNT(*)                                             AS voltas,
  COUNTIF(v.duracao_s      != lote.duracao_s)          AS tempo_diferente,
  COUNTIF(v.composto       != lote.composto)           AS pneu_diferente,
  COUNTIF(v.eh_entrada_box != lote.eh_entrada_box)     AS entrada_no_box_diferente
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada` AS v
JOIN `pdm-davi-2026.f1_silver.silver_voltas` AS lote
  USING (session_key, driver_number, lap_number)
JOIN `pdm-davi-2026.f1_silver.silver_sessoes` AS s USING (session_key)
WHERE v.origem = 'stream'
  AND v.duracao_s IS NOT NULL
GROUP BY s.nome_evento, v.replay_id
ORDER BY MAX(v._ts_processamento) DESC;
