# Front-end de BI

React + Vite + TypeScript + Recharts. Consome só a [API de BI](../bi-api/README.md); nunca o
BigQuery. Tema claro/escuro (segue o sistema, com botão).

| Aba | Dado | Origem |
|---|---|---|
| **Histórico** | ritmo por volta, estratégia de pneus e degradação, por corrida e piloto | batch (Silver/Gold) |
| **Ao vivo** | quem está pior que o previsto na última volta, ritmo, voltas chegando por SSE, latência | stream (Dataflow) |
| **Previsto × Real** | ranking de quem está pior que o previsto na corrida inteira, erro, real × previsto por volta e dispersão | stream (+ modelo) |
| **Saúde do pipeline** | batch × stream na view unificada, vazão, latência, DLQ por motivo | os dois |

Convenções que valem para o app todo:

- **Batch e stream nunca se misturam na mesma tela de corrida.** O título da corrida leva o selo
  `Histórico, do lote` (azul) ou `Do streaming` (laranja), sempre com ícone + texto.
- **Diferença é sempre real − previsto:** positiva (vermelho, `+`) é mais lento que o previsto.
- **O erro vem com a procedência:** o selo diz se a corrida é nova para o modelo ou se estava no
  treino (neste caso o erro é otimista). A data do treino é `MODELO_TREINADO_EM`, na API de BI.
- **Parado não é quebrado:** sem corrida em execução, a Saúde mostra "parado" em vez de falha. A API
  continua respondendo 503 nesse caso, que é o que a DAG do Airflow precisa.
- **Previsto e real da mesma volta** vêm da mesma linha; a chave é (corrida, piloto, volta).
- **Erros e vazios são visíveis:** API fora do ar, consulta ao BigQuery falhando, sem voltas
  novas há 60 s, e "ainda não há previsões" (parte 3). A tela anterior é mantida se só o refresh falha.
- **Acessibilidade:** todo gráfico tem "Ver tabela"; cor nunca é o único canal.
- Paleta geral validada com o `validate_palette.js` do guia de dataviz (claro e escuro). Pneus e
  equipes usam as cores do esporte, que não passam em todos os testes de daltonismo; por isso vêm
  sempre com a letra do composto, a sigla do piloto e o traço do segundo piloto da equipe.

## Executar

```bash
npm install

# sem GCP (terminal 1): API com dados simulados
cd ../bi-api && MOCK=1 uvicorn main:app --port 8080
# terminal 2
npm run dev                 # http://localhost:5173  (o Vite encaminha /api para a porta 8080)

npm test                    # formatadores, contas das telas e escolha da execução
npm run build               # tsc + build de produção
```

Em produção: `bash deploy.sh` (Cloud Run + nginx). Ele lê a URL da API de BI, a embute no build
(`VITE_API_URL`) e libera as duas URLs do front no CORS da API (`CORS_ORIGINS`). O deploy da API já
usa essa mesma lista como padrão, então redeployar só a API não tira o front do ar.
`DEMO=1 bash deploy.sh` deixa uma instância sempre ligada (véspera e dia da apresentação).

## Estrutura

```
src/
  api.ts          tipos (espelham bi-api/schemas.py) e fetch com erro tratado
  hooks.ts        useApi (consulta + polling), useAoVivo (SSE com reconexão), useRelogio
  format.ts       formatadores (1:23.412, "há 12 s"), cores e nomes dos pneus
  analise.ts      contas das telas: estratégia de pneus, torre, ranking
  equipes.ts      cor da equipe e traço do segundo piloto
  situacao.ts     parado × falha na aba Saúde
  theme.css       tokens claro/escuro
  components/f1   pneu, piloto, diferença, ranking e estratégia
  components/ui   Cartao, Kpi, selos, Carga (carregando/erro/vazio), tooltip
  pages/          Historico, AoVivo, PrevistoReal, Saude
```
