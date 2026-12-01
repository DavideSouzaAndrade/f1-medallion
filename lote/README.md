# Lote: corridas novas e reprocessamento

Traz as corridas novas da OpenF1 e recalcula Bronze, Silver e Gold. É o que a
DAG [`f1_lote`](../airflow/dags/f1_lote.py) orquestra, e roda também à mão.

O streaming grava a volta com o que se sabia naquele instante; o lote a
recalcula com a corrida inteira. Um é o agora, o outro é o definitivo.

| Arquivo | Papel |
|---|---|
| [`ingerir.sh`](ingerir.sh) | OpenF1 → Cloud Storage, só as sessões depois da marca d'água |
| [`dataform.sh`](dataform.sh) | roda uma camada no Dataform, com as verificações de qualidade dela |
| [`copia.sh`](copia.sh) | snapshots do que o lote recria, com expiração em 14 dias |
| [`conferencia.py`](conferencia.py) | compara uma foto de antes com uma de depois e aprova ou reprova |
| [`test_lote.py`](test_lote.py) | as regras acima, sem tocar na nuvem |

```bash
python lote/test_lote.py                            # offline

bash lote/copia.sh                                  # antes de reprocessar
DESDE=2026-09-07 bash lote/ingerir.sh 1             # meetings, sessions, drivers
DESDE=2026-09-07 bash lote/ingerir.sh 2             # laps, stints, pit, weather...
bash lote/dataform.sh bronze
bash lote/dataform.sh silver
bash lote/dataform.sh gold
python lote/conferencia.py                          # o que há agora
```

## Segurar uma corrida

```bash
SESSOES_FORA="11428" bash lote/dataform.sh bronze
```

A sessão fica no bucket e não entra no BigQuery; na execução seguinte, sem a
variável, entra. É como demonstrar o lote com dado novo sem depender da OpenF1
na hora: ela bloqueia o acesso gratuito durante sessão ao vivo (HTTP 401). O
filtro só impede a entrada, não apaga o que já foi carregado.

## Decisões

**O lote não retreina.** Os modelos usam `CREATE OR REPLACE MODEL`. A seleção
é por tag (`lote_bronze`, `lote_silver`, `lote_gold`), e nenhum modelo a tem.

**Sem telemetria.** `car_data` e `location` são 35 GiB por carga e o modelo de
pneu não as usa. A execução inteira do lote lê cerca de 4 GiB.

**`--refetch` sempre.** A carga de 07/09 gravou um arquivo vazio para cada
sessão que ainda não tinha acontecido, e arquivo vazio é checkpoint. Sem
`--refetch` a ingestão pula a corrida e ainda avança a marca d'água: ela se
perde em silêncio. Por isso também o `ingerir.sh` exige a marca ou uma data:
sem nenhuma, o `--refetch` rebaixaria o histórico inteiro.

**A lista de pilotos é recarregada inteira.** A OpenF1 publica os pilotos de
uma sessão antes de ela acontecer, e a lista muda depois. Com a carga por
sessão nova, a Bronze via a sessão "já carregada" e ficava com a lista de
setembro: 132 pilotos faltando e 44 sobrando nas corridas seguintes. Os demais
endpoints continuam incrementais.

**Conferir em vez de confiar no código de saída.** O job de ingestão termina
com sucesso mesmo quando a OpenF1 recusa o acesso. A conferência reprova se
uma corrida que já terminou continua sem voltas, se a Silver ou a Gold perdeu
linhas, ou se entrou uma sessão que deveria ter ficado de fora.

**Sem horário por padrão.** Com a VM desligada a maior parte do tempo, o
Airflow dispararia ao ligar a execução perdida. Para a rotina semanal, com a
VM sempre ligada: `F1_LOTE_CRON="0 9 * * 2"`.

## Medido em 01/12/2026

Primeira execução real, da máquina local, com as 45 sessões de setembro a
novembro e duas corridas seguradas (Las Vegas e Catar):

| etapa | tempo | resultado |
|---|---:|---|
| ingestão, ondas 1 e 2 | 15 min | 376 objetos, 0 falhas, marca d'água em 29/11 |
| bronze | 16 s | nenhuma linha antiga perdida; 10 verificações passaram |
| silver | 67 s | 245.298 → 269.720 voltas; 429 → 472 sessões |
| gold | 14 s | 85.982 → 92.787 linhas |
| conferência | — | 8 corridas novas, 2 seguradas, nenhum problema |

Sem a ingestão são cerca de 100 s. O histórico antigo foi comparado linha a
linha com a cópia: só `gap_medio_a_frente` mudou, em 687 voltas, e no máximo
0,001 s (arredondamento da média em ponto flutuante). A sprint de Singapura
não tem linha na Gold porque foi toda na chuva, com intermediários.

Segunda execução, pela DAG no Airflow: pulou a ingestão e trouxe Las Vegas em
**99 s** (bronze 9 s, silver 61 s, gold 9 s). Terceira, com as mesmas opções e
o streaming rodando: 95 s, e os totais não mudaram (270.709 voltas na Silver,
nenhuma chave repetida; 93.633 linhas na Gold).
