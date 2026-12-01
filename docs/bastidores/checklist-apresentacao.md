# Roteiro de apresentação

Duas listas: o que fazer **na véspera**, com calma, e o que fazer **na hora**,
com o professor olhando. A separação é o ponto — nada que possa falhar
deveria acontecer ao vivo.

Tudo que custa dinheiro aparece marcado com 💰 e tem a linha de desligar.

---

## Na véspera

### 1. Ligar a instância garantida da API 💰

```bash
gcloud run services update f1-api --region=us-central1 --min-instances=1
```

A API carrega um SavedModel do TensorFlow: 33 s de container, e o Cloud Run
pode levar mais de um minuto só para alocar instância. A DAG aquece a API
antes de publicar e absorve isso, mas na véspera é barato ter as duas
proteções.

Custa ~US$ 1,20 por dia ligada. **Desligar depois da apresentação:**

```bash
gcloud run services update f1-api --region=us-central1 --min-instances=0
```

Conferir que está quente (deve responder em menos de 1 s):

```bash
curl -s -o /dev/null -w "%{http_code} em %{time_total}s\n" \
  -X POST https://f1-api-ytz2c7b2wq-uc.a.run.app/predict \
  -H "Content-Type: application/json" \
  -d '{"instancias":[{"composto":"MEDIUM","idade_pneu":20,"volta_no_stint":20,
       "volta_corrida":23,"gap_medio_a_frente":3.3,"temp_pista":53.8,
       "temp_ar":32.4,"umidade":37.5,"circuito":"Monza","circuit_type":"Permanent"}]}'
```

**A API de BI e o front têm o mesmo problema.** Os dois estão com
`min-instances=0`: desligam sozinhos quando ninguém usa e, no primeiro acesso
depois disso, levam alguns segundos para ligar, mais a primeira consulta ao
BigQuery. É o "Conectando…" na frente do professor, e também a espera que os
sensores do Airflow encontram ao chamar a API de BI. Ligar uma instância de
cada:

```bash
gcloud run services update f1-bi-api      --region=us-central1 --min-instances=1
gcloud run services update f1-bi-frontend --region=us-central1 --min-instances=1
```

Custo: não medido. Os dois são menores que a f1-api (512 MiB e 256 MiB,
contra 2 GiB), então deve ficar abaixo dos ~US$ 1,20 por dia dela.
**Desligar depois da apresentação:**

```bash
gcloud run services update f1-bi-api      --region=us-central1 --min-instances=0
gcloud run services update f1-bi-frontend --region=us-central1 --min-instances=0
```

**Se precisar redeployar um dos dois depois de ligar**, use `DEMO=1`
(`DEMO=1 bash bi-api/deploy.sh`, `DEMO=1 bash bi-frontend/deploy.sh`). Sem
ele, o deploy volta a instância para zero.

### 2. Subir o Airflow local, para a interface

```bash
cd airflow
export GCLOUD_CONFIG="$HOME/.config/gcloud"
mkdir -p logs && docker compose up -d --build   # interface: http://localhost:8080
```

Há **dois** caminhos para a interface, e os dois estão testados.

**O da VM, por IAP** (preferido, porque mostra o Airflow rodando na nuvem):

```bash
gcloud compute start-iap-tunnel f1-airflow 8080 \
  --local-host-port=localhost:8080 --zone=us-central1-a
```

Não precisa de SSH — o que é essencial, porque o SSH não atende conta
externa à organização do projeto. A regra de firewall e a tag já existem.

**O local**, se o túnel falhar ou a rede estiver instável: roda a **mesma**
DAG, chamando o **mesmo** `gcloud` e o **mesmo** Beam, subindo o Dataflow no
**mesmo** projeto. Muda só onde o scheduler mora. Então:

| | para quê |
|---|---|
| VM `f1-airflow` | provar que a orquestração roda na nuvem |
| Airflow local | a interface para mostrar ao vivo, com grafo e logs |

Custo zero (é a sua máquina). **Não subir os dois ao mesmo tempo** — dois
schedulers disparando a mesma DAG tentariam subir dois jobs do Dataflow na
mesma assinatura, o que é cobrança dobrada. O `subir.sh` recusa o segundo,
mas é melhor não depender disso.

### 3. Ligar a VM do Airflow, se for mostrar a orquestração na nuvem 💰

```bash
gcloud compute instances start f1-airflow --zone=us-central1-a
```

O `restart: unless-stopped` do compose religa os contêineres no boot, e o
volume do Postgres preserva o histórico de execuções. Custa ~US$ 0,80 por
dia ligada. **Desligar depois:**

```bash
gcloud compute instances stop f1-airflow --zone=us-central1-a
```

Conferir que o scheduler voltou (sem SSH, pelo console serial):

```bash
gcloud compute instances get-serial-port-output f1-airflow \
  --zone=us-central1-a | grep 'command("/bin/bash")' | tail -10
```

### 4. Rodar o fim a fim uma vez, inteiro

Disparar a DAG `f1_pipeline_fim_a_fim` e deixar terminar. Serve para três
coisas: aquecer tudo, deixar dado fresco no BI, e descobrir qualquer
problema **com um dia de sobra**.

### 5. Conferir que o BI tem o que mostrar

```sql
SELECT origem, COUNT(*) AS voltas
FROM `pdm-davi-2026.f1_silver.vw_voltas_unificada`
GROUP BY origem;
```

Os dois lados precisam ter linha: `batch` é o histórico do Dataform,
`stream` é o que o Dataflow gravou. **É essa consulta que mostra a relação
entre lote e streaming que o Trabalho 2 pede.**

```sql
-- previsto × real na mesma linha, que é o que o Trabalho 3 cobra
SELECT lap_number, driver_number, duracao_s, tempo_previsto_s,
       ROUND(tempo_previsto_s - duracao_s, 2) AS erro_s, modelo_versao
FROM `pdm-davi-2026.f1_stream.voltas`
WHERE tempo_previsto_s IS NOT NULL
ORDER BY _ts_processamento DESC LIMIT 10;
```

### 6. Abrir o front e clicar em tudo

**Use esta URL, e não outra:**

```
https://f1-bi-frontend-418113305910.us-central1.run.app
```

O Cloud Run expõe cada serviço em **duas** URLs — uma com o número do
projeto e outra com um hash (`f1-bi-frontend-ytz2c7b2wq-uc.a.run.app`). As
duas servem a mesma página, e a API de BI só responde às origens listadas no
`CORS_ORIGINS`; o navegador manda a origem exata. Os dois `deploy.sh` (o do
front e, agora por padrão, o da API) liberam as duas URLs. Se alguma delas
mostrar **"Não foi possível falar com a API de BI"** em todas as telas, a
lista foi sobrescrita: parece a API fora do ar, e não é. Rode
`bash bi-frontend/deploy.sh` de novo, que regrava a lista.

As quatro telas: Histórico, Ao vivo, Previsto × Real, Saúde.

Na tela **Previsto × Real**, confira qual execução está selecionada. A
tela abre na mais recente que esteja **em curso ou completa**, e o seletor
mostra quantas voltas cada uma tem ("151 de 1.108 voltas"). Uma execução
curta (um teste de 6 voltas, por exemplo) mostra a faixa **"Amostra
pequena"**: com tão poucas voltas a previsão sai quase constante e o modelo
parece pior do que é. Na execução do dia, o MAE foi de 4,09 s (01/11).

O gráfico de dispersão usa a **mesma escala nos dois eixos**, então a
diagonal tracejada (previsto = real) vai de canto a canto. Se perguntarem
por que os pontos formam uma faixa quase horizontal: o modelo é uma regressão
linear e prevê numa faixa estreita (84,9 a 87,7 s em Monza, contra 83,5 a
98,8 s reais, com o pico no safety car). O gráfico mostra isso como é.

### 7. Garantir que não há job do Dataflow de pé 💰

```bash
gcloud dataflow jobs list --region=us-central1 --status=active
```

Lista vazia = ninguém pagando. Se tiver algo:
`ESPERAR=1 bash streaming/parar.sh`

---

## Na hora

### Antes de começar a falar

**Desligar a VPN, se estiver usando.** Em 01/11 uma VPN ativa quebrou a
resolução de `github.com`, `dl.google.com` e `tunnel.cloudproxy.app`, e os
erros aparecem como falhas de permissão ou de serviço — cinco vezes, até
descobrirmos a causa. Num palco isso custaria minutos preciosos.


```bash
# nada de pé do dia anterior
gcloud dataflow jobs list --region=us-central1 --status=active

# a API está quente
curl -s -o /dev/null -w "%{http_code} em %{time_total}s\n" \
  https://f1-api-ytz2c7b2wq-uc.a.run.app/health
```

### O plano: uma corrida em tempo real, ligada antes

Ensaiado em 02/11, da máquina do Fred, com o Airflow local.

**45 a 60 min antes de entrar**, disparar a DAG com uma corrida seca e sem
bandeira vermelha, no ritmo real:

```bash
curl -s -u admin:admin -X POST -H "Content-Type: application/json" \
  -d '{"conf":{"session_key":"11253","fator":"1","injetar_invalidos":"0.01"}}' \
  http://localhost:8080/api/v1/dags/f1_pipeline_fim_a_fim/dagRuns
```

- A 11253 é o GP do Japão de 2026: ~1h33 de replay no ritmo real (cabe no
  limite de 2 h do job), 1.108 voltas, nenhuma volta com pneu de chuva e no
  máximo 1,6 min sem volta. A 9839 (Abu Dhabi 2025) também
  serve. **Não usar a 11361 (Monza)**: a bandeira vermelha deixa a tela 32 min
  sem nenhuma volta no ritmo real.
- O replay começa ~4 min depois do disparo (API, Dataflow, worker) e chega
  ~14 voltas por minuto. A tela Ao vivo se mexe o tempo todo.
- A volta 1 recebe previsão ruim (no começo da corrida a mediana parcial ainda
  não filtra a largada). Mais um motivo para disparar com antecedência: na
  hora da apresentação ela já ficou para trás.

**Para mostrar a DLQ na hora**, com o professor olhando:

```bash
cd producer && .venv/bin/python injetar_dlq.py
```

Publica uma volta real quebrada de cada um dos quatro jeitos do contrato. Em
~1 s elas estão em `f1_stream.voltas_dlq`, cada uma com o motivo; mostrar o
gráfico "Rejeitados por motivo" na tela Saúde e a consulta que o script
imprime, que traz a mensagem crua ao lado do motivo.

**Para parar, depois da apresentação:**

```bash
bash producer/parar.sh
```

Cancela a execução do gerador. A DAG não tenta de novo (a tarefa do gerador
tem `retries=0`) e drena o Dataflow sozinha em ~4 min; a execução termina
como `success`. Conferido no ensaio: nenhuma execução nova do gerador foi
criada depois do cancelamento.

### A demonstração ao vivo (replay acelerado)

O jeito anterior, ainda válido para um teste rápido.

**Disparar a DAG e falar enquanto ela roda.** Com o padrão novo — corrida
inteira, fator 10 — a sequência leva **~25 minutos**, dos quais **~14 são
de replay**: tempo de mostrar, explicar e responder pergunta.

Três formas de disparar, da mais visual à mais direta:

```bash
# 1. pela interface do Airflow (melhor para apresentar)
gcloud compute start-iap-tunnel f1-airflow 8080 \
  --local-host-port=localhost:8080 --zone=us-central1-a
#    http://localhost:8080  ->  f1_pipeline_fim_a_fim  ->  botão ▶

# 2. pela API REST, com parâmetros
curl -s -u admin:admin -X POST -H "Content-Type: application/json" \
  -d '{"conf":{"session_key":"11361","fator":"10"}}' \
  http://localhost:8080/api/v1/dags/f1_pipeline_fim_a_fim/dagRuns

# 3. para uma demonstração curta, acelere: fator 30 => ~5 min de replay
#    {"conf":{"session_key":"11361","fator":"30"}}
```

| parâmetro | padrão | efeito |
|---|---|---|
| `fator` | `10` | aceleração: 10 dá ~14 min de replay, 30 dá ~5 min |
| `minutos` | vazio | vazio = corrida inteira; `30` corta nos 30 primeiros minutos |
| `session_key` | `11361` | a corrida |
| `injetar_invalidos` | `0.01` | fração corrompida de propósito, para a DLQ |

Cada tarefa dá assunto:

| tarefa | o que contar enquanto roda |
|---|---|
| `aquecer_f1_api` | por que ela existe: 33 s de SavedModel contra 10 s de timeout do Dataflow |
| `subir_dataflow` | por que antes do gerador, e não em paralelo |
| `esperar_dataflow_pronto` | `Running` é o estado do job, não do worker |
| `disparar_gerador` | o replay no fator 30: 2 h de corrida em 4 min |
| `esperar_stream_saudavel` | as quatro checagens do painel de saúde |
| `drenar_dataflow` | `ALL_DONE`: a tarefa que roda mesmo se tudo falhar, porque o job cobra por hora |

**Enquanto o gerador publica**, abrir a tela *Ao vivo* do front: as voltas
aparecem com `tempo_previsto_s` preenchido. É a prova de que o Dataflow
chamou a API durante o processamento — os 35% da nota.

A faixa no topo da tela diz **"Replay · em curso"** enquanto chega evento, e
**"Replay · encerrado"** quando para. Vale apontar: o sistema distingue
procedência (replay ou feed real, que não muda) de atividade (acontecendo
ou não, que muda sozinha), e só a primeira está gravada na linha.

**Se alguém perguntar "e se a API cair?"**: a volta é gravada com previsão
nula e o painel a mostra como pendente. O evento nunca se perde. Está
testado em `streaming/test_predicao.py`, nos cinco modos de falha.

### Depois da apresentação 💰

```bash
bash producer/parar.sh            # se a corrida em tempo real ainda estiver rodando
ESPERAR=1 bash streaming/parar.sh # só se a DAG não tiver drenado sozinha
gcloud compute instances stop f1-airflow --zone=us-central1-a
gcloud run services update f1-api --region=us-central1 --min-instances=0
gcloud run services update f1-bi-api      --region=us-central1 --min-instances=0
gcloud run services update f1-bi-frontend --region=us-central1 --min-instances=0
gcloud dataflow jobs list --region=us-central1 --status=active   # tem que vir vazio
```

---

## Se der errado ao vivo

| sintoma | causa provável | o que fazer |
|---|---|---|
| voltas aparecem sem `tempo_previsto_s` | API fria ou fora | `curl .../health`; a DAG continua, as voltas entram sem previsão |
| `esperar_stream_saudavel` falhando | o gerador não publicou, ou o Dataflow não subiu | olhar `disparar_gerador` e `subir_dataflow` no Airflow |
| nenhuma volta chegando | job do Dataflow não está consumindo | `gcloud dataflow jobs list --region=us-central1 --status=active` |
| `subir_dataflow` falha com "já existe job ativo" | sobrou job da véspera | `ESPERAR=1 bash streaming/parar.sh` e disparar de novo |
| DLQ com muita coisa | normal: o gerador injeta 1% de propósito | mostrar como recurso, não como defeito |
| `Could not resolve host` / `NameResolutionError` / `nodename nor servname provided` | **DNS, não o projeto** — em 01/11 a causa foi uma **VPN ativa** | desligar a VPN. Testar com `python3 -c "import socket; print(socket.gethostbyname('"'"'github.com'"'"'))"` |
| front mostra "Não foi possível falar com a API de BI" | o `CORS_ORIGINS` da API não lista a URL aberta (alguém sobrescreveu a lista) | abrir `https://f1-bi-frontend-418113305910.us-central1.run.app`; depois, `bash bi-frontend/deploy.sh` regrava a lista |
| primeira tela demora ou fica em "Conectando…" | partida a frio: API de BI ou front com `min-instances=0` | esperar uns segundos e recarregar; para não acontecer, item 1 da véspera |
| "Previsto × Real" com previsão quase constante | execução curta selecionada (faixa "Amostra pequena") | trocar no seletor para a execução completa ou a em curso |

**A carta na manga:** se o ao vivo falhar, o BigQuery tem as execuções
anteriores. `SELECT ... FROM f1_stream.voltas WHERE tempo_previsto_s IS NOT
NULL` mostra previsão e tempo real na mesma linha, com `replay_id` e
`_ts_processamento` provando quando foi gravado. A demonstração não depende
de dar tudo certo na hora.

---

## Números para ter na ponta da língua

| | |
|---|---|
| voltas processadas na corrida inteira | **1.055**, zero duplicata |
| voltas conferidas contra o lote | **1.052 de 1.052** iguais em duração, composto e temperatura |
| soma dos setores vs duração | **1.003 de 1.003** dentro de 1 s |
| voltas aptas com previsão | **938 de 938** |
| latência mediana, Pub/Sub → BigQuery, predição incluída | **1,70 s** |
| latência p95 | 3,35 s |
| erro do modelo (MAE) em corridas novas, circuito conhecido | **1,76 s** sobre voltas de ~95 s (1,9%); 1,13 s em Monza, que estava no treino |
| mensagens por corrida | ~27.000, ~110/s no fator 30 |
| mensagens por volta emitida | ~26 |
| custo de uma rodada completa | ~US$ 0,04 a 0,06 |
| DirectRunner × Dataflow, latência mediana | 60 s × 4,15 s (**14×**) |
