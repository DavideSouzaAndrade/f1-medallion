-- O modelo em producao aplicado as corridas posteriores ao treino dele, com
-- as variaveis da Gold. E de onde vem o 1,76 s do README: a media das
-- corridas em circuito conhecido.

WITH previsto AS (
  SELECT session_key, circuito, alvo_duracao_s, predicted_alvo_duracao_s
  FROM ML.PREDICT(
    MODEL `pdm-davi-2026.f1_gold.modelo_degradacao_pneu`,
    (SELECT * REPLACE (IFNULL(gap_medio_a_frente, 99.0) AS gap_medio_a_frente)
     FROM `pdm-davi-2026.f1_gold.gold_degradacao_pneu`
     WHERE temp_pista IS NOT NULL))
),

marcado AS (
  SELECT
    p.*,
    s.data_inicio_agendada > TIMESTAMP('2026-09-11 00:00:00+00') AS nova,
    LOGICAL_OR(s.data_inicio_agendada <= TIMESTAMP('2026-09-11 00:00:00+00'))
      OVER (PARTITION BY p.circuito)                             AS circuito_no_treino
  FROM previsto AS p
  JOIN `pdm-davi-2026.f1_silver.silver_sessoes` AS s USING (session_key)
)

SELECT
  IF(circuito_no_treino, 'circuito conhecido', 'circuito inedito')          AS grupo,
  IF(GROUPING(circuito) = 1, 'TODOS', circuito)                             AS pista,
  COUNT(*)                                                                  AS voltas,
  ROUND(AVG(ABS(alvo_duracao_s - predicted_alvo_duracao_s)), 2)             AS erro_medio_s,
  ROUND(AVG(alvo_duracao_s - predicted_alvo_duracao_s), 2)                  AS acima_do_previsto_s
FROM marcado
WHERE nova
GROUP BY GROUPING SETS ((circuito_no_treino, circuito), (circuito_no_treino))
ORDER BY grupo, GROUPING(circuito) DESC, erro_medio_s;
