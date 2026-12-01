# Consultas finais

As perguntas que o projeto responde, prontas para colar no console do BigQuery
(projeto `pdm-davi-2026`). As que correspondem a uma tela do BI dão o mesmo
número que ela mostra.

| Consulta | Responde | Tela do BI |
|---|---|---|
| [01](01_historico_e_streaming.sql) | quanto veio do lote e quanto do streaming? | Saúde |
| [02](02_previsao_ao_vivo_x_lote.sql) | o que foi previsto ao vivo, e o que de fato aconteceu? | Previsto × Real |
| [03](03_quem_esta_pior_que_o_previsto.sql) | quem está pior que o previsto? | Ao vivo e Previsto × Real |
| [04](04_erro_por_execucao.sql) | quanto o modelo erra, em corrida nova e em corrida do treino? | Previsto × Real |
| [05](05_latencia.sql) | quanto tempo do Pub/Sub ao BigQuery, com a previsão no meio? | Saúde |
| [06](06_rejeitados_dlq.sql) | o que foi rejeitado, e por quê? | Saúde |
| [07](07_degradacao_do_pneu.sql) | quanto custa cada volta de uso do pneu? | Histórico |
| [08](08_o_que_o_lote_corrige.sql) | o que o lote sabe que o ao vivo não sabia? | — |
| [09](09_erro_em_corridas_novas.sql) | quanto o modelo erra em corridas que nunca viu? | — |
| [10](10_analise_da_dlq.sql) | que defeito cada rejeitada tinha, e alguma volta se perdeu por isso? | — |

O SQL de cada tela do BI está em [`bi-api/repo_bq.py`](../bi-api/repo_bq.py), e
o das camadas em [`definitions/`](../definitions). A avaliação do modelo no
conjunto reservado do treino está em [`model/avaliar.sql`](../model/avaliar.sql).

Para validar todas sem executar (nem cobrar):

```bash
for f in consultas/*.sql; do
  bq query --project_id=pdm-davi-2026 --nouse_legacy_sql --dry_run < "$f"
done
```
