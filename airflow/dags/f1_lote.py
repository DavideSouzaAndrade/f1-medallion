"""DAG do lote: traz as corridas novas e recalcula Bronze, Silver e Gold.

    fotografar_antes ──▶ ha_ingestao ──┬──▶ ingerir_metadados ──▶ ingerir_voltas ──┐
                                       └──▶ ingestao_pulada ───────────────────────┤
                                                                                   ▼
                               conferir_lote ◀── gold ◀── silver ◀── bronze ◀──────┘

E a outra metade da arquitetura: a f1_pipeline_fim_a_fim cuida do agora, esta
cuida do definitivo. O streaming grava a volta com o que se sabia naquele
instante; o lote a recalcula com a corrida inteira, e acerta o que ao vivo
era impossivel saber -- em Monza, a entrada no box de 22 voltas sai diferente
nos dois caminhos (docs/arquitetura.md, "Limites conhecidos").

Tres decisoes:

1. Cada camada e uma tarefa, e as assertions dela rodam junto. Uma chave
   duplicada na Silver para a DAG antes de chegar a Gold.

2. `conferir_lote` compara uma foto de antes com uma de depois. O job de
   ingestao sai com sucesso mesmo quando a OpenF1 recusa o acesso, entao o
   codigo de saida nao prova que o dado chegou (lote/conferencia.py).

3. O modelo NAO e retreinado aqui. Os modelos usam CREATE OR REPLACE MODEL, e
   uma carga de rotina trocaria o modelo em uso sem ninguem decidir.

Parametros, no formulario do botao Trigger:

- `pular_ingestao`: usa so o que ja esta no bucket. Na apresentacao, para nao
  depender da OpenF1, que bloqueia o acesso gratuito durante sessao ao vivo.
- `sessoes_fora`: sessoes que ficam no bucket sem entrar no BigQuery.
- `desde`: data inicial da ingestao; vazio usa a marca d'agua.
"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator, PythonOperator
from airflow.utils.trigger_rule import TriggerRule

PROJETO = os.environ.get("PROJECT_ID", "pdm-davi-2026")
REGIAO = os.environ.get("REGIAO", "us-central1")
RAIZ = os.environ.get("F1_RAIZ", "/opt/f1-medallion")

# Espaco no fim de todo bash_command: ver a explicacao em f1_pipeline.py.
FIM = " "

AMBIENTE = {"PROJECT_ID": PROJETO, "REGIAO": REGIAO}


def _conferencia():
    # Import tardio: o modulo mora no repositorio montado, e nao na pasta de
    # DAGs, para rodar tambem fora do Airflow (lote/test_lote.py).
    if f"{RAIZ}/lote" not in sys.path:
        sys.path.insert(0, f"{RAIZ}/lote")
    import conferencia

    return conferencia


def _fotografar():
    return _conferencia().fotografar()


def _escolher(params):
    return "ingestao_pulada" if params["pular_ingestao"] else "ingerir_metadados"


def _conferir(ti, params):
    c = _conferencia()
    antes = ti.xcom_pull(task_ids="fotografar_antes")
    problemas, resumo = c.julgar(antes, c.fotografar(), c.ler_sessoes(params["sessoes_fora"]))
    print("\n".join(resumo))
    if problemas:
        # Sem nova tentativa: conferir de novo o mesmo dado da no mesmo.
        raise AirflowFailException("lote reprovado:\n- " + "\n- ".join(problemas))
    print("lote aprovado")


with DAG(
    "f1_lote",
    description="Ingere as corridas novas e recalcula Bronze, Silver e Gold",
    start_date=datetime(2026, 11, 1),
    # Sem horario por padrao, e de proposito. A VM fica desligada a maior
    # parte do tempo, e com horario o Airflow dispararia ao ligar a execucao
    # perdida -- no meio de uma demonstracao, por exemplo. Para a rotina
    # semanal, com a VM sempre ligada: F1_LOTE_CRON="0 9 * * 2", a terca
    # depois do GP, quando a carencia de 24 h da ingestao ja passou.
    schedule=os.environ.get("F1_LOTE_CRON") or None,
    catchup=False,
    # Duas cargas juntas gravariam a mesma sessao duas vezes na Bronze: o
    # anti-join de uma nao enxerga o que a outra ainda esta inserindo.
    max_active_runs=1,
    default_args={"owner": "frente-a", "retries": 1, "retry_delay": timedelta(seconds=30)},
    # "null" nos campos de texto: sem ele o formulario os marca como
    # obrigatorios e nao deixa disparar com o campo vazio. Por isso tambem o
    # `or ''` nos templates: o vazio chega como None.
    params={
        "pular_ingestao": Param(
            False, type="boolean", title="Pular a ingestao",
            description="Usa so os arquivos que ja estao no Cloud Storage."),
        "sessoes_fora": Param(
            None, type=["null", "string"], title="Sessoes a deixar de fora",
            description="Ex.: 11420 11428. Ficam no bucket e nao entram no BigQuery."),
        "desde": Param(
            None, type=["null", "string"], title="Ingerir desde",
            description="AAAA-MM-DD. Vazio usa a marca d'agua da ultima ingestao."),
    },
    tags=["f1", "lote"],
    doc_md=__doc__,
) as dag:

    fotografar_antes = PythonOperator(task_id="fotografar_antes", python_callable=_fotografar)

    ha_ingestao = BranchPythonOperator(task_id="ha_ingestao", python_callable=_escolher)

    def ingerir(nome: str, onda: int) -> BashOperator:
        return BashOperator(
            task_id=nome,
            bash_command=f"cd {RAIZ} && bash lote/ingerir.sh {onda}{FIM}",
            env={**AMBIENTE, "DESDE": "{{ params.desde or '' }}"},
            append_env=True,
            # ~8 requisicoes por sessao, a 25 por minuto.
            execution_timeout=timedelta(hours=2),
        )

    ingerir_metadados = ingerir("ingerir_metadados", 1)
    ingerir_voltas = ingerir("ingerir_voltas", 2)
    ingestao_pulada = EmptyOperator(task_id="ingestao_pulada")

    def camada(nome: str, **extra) -> BashOperator:
        return BashOperator(
            task_id=nome,
            bash_command=f"cd {RAIZ} && bash lote/dataform.sh {nome}{FIM}",
            env={**AMBIENTE, "SESSOES_FORA": "{{ params.sessoes_fora or '' }}"},
            append_env=True,
            execution_timeout=timedelta(minutes=20),
            **extra,
        )

    # Um dos dois ramos e sempre pulado: basta o outro ter dado certo.
    bronze = camada("bronze", trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS)
    silver = camada("silver")
    gold = camada("gold")

    conferir_lote = PythonOperator(task_id="conferir_lote", python_callable=_conferir)

    fotografar_antes >> ha_ingestao >> [ingerir_metadados, ingestao_pulada]
    ingerir_metadados >> ingerir_voltas
    [ingerir_voltas, ingestao_pulada] >> bronze >> silver >> gold >> conferir_lote
