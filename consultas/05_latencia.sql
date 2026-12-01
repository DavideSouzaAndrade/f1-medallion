-- Do Pub/Sub ao BigQuery, com a chamada a API no meio: latencia e vazao por
-- minuto da ultima corrida. Aba "Saude do pipeline".

WITH voltas AS (
  SELECT *
  FROM `pdm-davi-2026.f1_stream.voltas`
  WHERE replay_id = (SELECT replay_id
                     FROM `pdm-davi-2026.f1_stream.voltas`
                     ORDER BY ts_evento DESC LIMIT 1)
  QUALIFY ROW_NUMBER() OVER (PARTITION BY evento_id ORDER BY _ts_processamento) = 1
)

SELECT
  TIMESTAMP_TRUNC(ts_evento, MINUTE)                  AS minuto_utc,
  COUNT(*)                                            AS voltas,
  COUNTIF(tempo_previsto_s IS NOT NULL)               AS com_previsao,
  APPROX_QUANTILES(latencia_ms, 100)[SAFE_OFFSET(50)] AS p50_ms,
  APPROX_QUANTILES(latencia_ms, 100)[SAFE_OFFSET(95)] AS p95_ms
FROM voltas
GROUP BY minuto_utc
ORDER BY minuto_utc;
