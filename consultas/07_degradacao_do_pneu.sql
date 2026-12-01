-- Quanto cada volta de uso custa, por composto, na corrida mais recente do
-- historico. Aba "Historico". E a Gold que treina o modelo.

SELECT
  s.nome_evento,
  g.composto,
  g.idade_pneu,
  ROUND(AVG(g.alvo_duracao_s), 3) AS tempo_medio_s,
  COUNT(*)                        AS voltas
FROM `pdm-davi-2026.f1_gold.gold_degradacao_pneu` AS g
JOIN `pdm-davi-2026.f1_silver.silver_sessoes` AS s USING (session_key)
WHERE g.session_key = (SELECT session_key
                       FROM `pdm-davi-2026.f1_silver.silver_sessoes`
                       WHERE eh_corrida AND tem_dado
                       ORDER BY data_inicio_agendada DESC LIMIT 1)
GROUP BY s.nome_evento, g.composto, g.idade_pneu
HAVING COUNT(*) >= 3
ORDER BY g.composto, g.idade_pneu;
