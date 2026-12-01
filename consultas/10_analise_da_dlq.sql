-- O que ha dentro da DLQ, e se custou alguma volta. Olha a ultima corrida que
-- passou pelo streaming.
--
-- O tipo do registro (volta, intervalo, pneu...) sai dos campos do JSON, que
-- fica guardado cru. Nas mensagens que sao de uma volta e ainda dizem de qual,
-- a consulta confere se aquela volta chegou a ser gravada mesmo assim.

WITH ultima AS (
  SELECT replay_id, session_key, MIN(ts_evento) AS inicio, MAX(_ts_processamento) AS fim
  FROM `pdm-davi-2026.f1_stream.voltas`
  GROUP BY replay_id, session_key
  ORDER BY fim DESC
  LIMIT 1
),

rejeitadas AS (
  SELECT d.motivo, d.evento_bruto, SAFE.PARSE_JSON(d.evento_bruto) AS j, u.replay_id
  FROM `pdm-davi-2026.f1_stream.voltas_dlq` AS d
  JOIN ultima AS u
    ON d._ts_processamento BETWEEN TIMESTAMP_SUB(u.inicio, INTERVAL 5 MINUTE)
                               AND TIMESTAMP_ADD(u.fim, INTERVAL 5 MINUTE)
),

classificadas AS (
  SELECT
    motivo,
    replay_id,
    CASE
      WHEN REGEXP_CONTAINS(evento_bruto, r'"(duration_sector_1|is_pit_out_lap|lap_duration)"') THEN 'volta'
      WHEN evento_bruto LIKE '%"gap_to_leader"%'     THEN 'intervalo'
      WHEN evento_bruto LIKE '%"interval"%'          THEN 'intervalo'
      WHEN evento_bruto LIKE '%"tyre_age_at_start"%' THEN 'pneu'
      WHEN evento_bruto LIKE '%"track_temperature"%' THEN 'clima'
      WHEN evento_bruto LIKE '%"pit_duration"%'      THEN 'box'
      ELSE 'nao identificado'
    END AS registro,
    CASE
      WHEN j IS NULL THEN 'texto cortado'
      WHEN JSON_VALUE(j, '$.session_key') IS NULL THEN 'sem session_key'
      WHEN SAFE_CAST(JSON_VALUE(j, '$.driver_number') AS INT64) IS NULL
        THEN CONCAT('driver_number = ', IFNULL(JSON_VALUE(j, '$.driver_number'), 'ausente'))
      ELSE 'corpo ok: o problema e o topico'
    END AS defeito,
    SAFE_CAST(JSON_VALUE(j, '$.driver_number') AS INT64) AS driver_number,
    SAFE_CAST(JSON_VALUE(j, '$.lap_number')    AS INT64) AS lap_number
  FROM rejeitadas
)

SELECT
  c.motivo,
  c.defeito,
  c.registro,
  COUNT(*)                                                        AS mensagens,
  COUNTIF(c.registro = 'volta' AND c.driver_number IS NOT NULL AND c.lap_number IS NOT NULL)
                                                                  AS identificam_a_volta,
  COUNTIF(c.registro = 'volta' AND v.evento_id IS NOT NULL)       AS volta_gravada_mesmo_assim
FROM classificadas AS c
LEFT JOIN (
  SELECT DISTINCT replay_id, driver_number, lap_number, evento_id
  FROM `pdm-davi-2026.f1_stream.voltas`
) AS v USING (replay_id, driver_number, lap_number)
GROUP BY c.motivo, c.defeito, c.registro
ORDER BY mensagens DESC;
