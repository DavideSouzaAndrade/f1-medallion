"""Conferencia do lote: compara o BigQuery antes e depois de carregar.

Existe porque "o comando terminou com sucesso" nao prova que o dado chegou:

- o job de ingestao sai com codigo 0 mesmo quando a OpenF1 recusa o acesso
  (HTTP 401, durante uma sessao ao vivo) ou quando algumas requisicoes falham;
- um arquivo vazio no bucket e um checkpoint valido, e a Bronze o ignora;
- as assertions do Dataform olham o que esta na tabela, nao o que falta nela.

As regras ficam em julgar(), que nao fala com o BigQuery e roda offline no
test_lote.py. Quem consulta e fotografar().

    python lote/conferencia.py     # mostra a foto de agora
"""

from __future__ import annotations

import os
import re
from datetime import datetime, timedelta, timezone
from typing import Any

PROJETO = os.environ.get("PROJECT_ID", "pdm-davi-2026")

# A ingestao espera 24 h para a OpenF1 consolidar a sessao (GRACE_HOURS). As
# duas horas a mais cobrem corrida que atrasa: date_end e o horario nominal.
CARENCIA = timedelta(hours=26)

_FOTO = """
SELECT
  (SELECT COUNT(*) FROM `{p}.f1_silver.silver_voltas`)                     AS voltas_silver,
  (SELECT COUNT(*) FROM `{p}.f1_gold.gold_degradacao_pneu`)                AS linhas_gold,
  (SELECT COUNT(DISTINCT session_key) FROM `{p}.f1_silver.silver_voltas`)  AS sessoes_silver
"""

_CORRIDAS = """
WITH na_silver AS (
  SELECT session_key, COUNT(*) AS voltas FROM `{p}.f1_silver.silver_voltas` GROUP BY 1
),
na_gold AS (
  SELECT session_key, COUNT(*) AS linhas FROM `{p}.f1_gold.gold_degradacao_pneu` GROUP BY 1
)
SELECT
  s.session_key, s.circuito, s.session_name,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%S+00:00', s.data_fim_agendada) AS fim,
  IFNULL(s.foi_cancelada, FALSE) AS cancelada,
  IFNULL(v.voltas, 0) AS voltas,
  IFNULL(g.linhas, 0) AS linhas_gold
FROM `{p}.f1_silver.silver_sessoes` s
LEFT JOIN na_silver v USING (session_key)
LEFT JOIN na_gold g USING (session_key)
WHERE s.eh_corrida AND NOT s.eh_teste
  AND s.year = EXTRACT(YEAR FROM CURRENT_DATE())
ORDER BY s.data_fim_agendada
"""


def ler_sessoes(texto: Any) -> set[int]:
    """"11420, 11428" -> {11420, 11428}. Aceita qualquer separador."""
    return {int(n) for n in re.findall(r"\d+", str(texto or ""))}


def fotografar(cliente: Any = None, projeto: str = PROJETO) -> dict[str, Any]:
    """O que ha na Silver e na Gold agora."""
    if cliente is None:
        from google.cloud import bigquery

        cliente = bigquery.Client(project=projeto, location="US")
    foto = dict(next(iter(cliente.query(_FOTO.format(p=projeto)).result())))
    foto["corridas"] = [dict(r) for r in cliente.query(_CORRIDAS.format(p=projeto)).result()]
    return foto


def julgar(antes: dict[str, Any], depois: dict[str, Any], fora: set[int],
           agora: datetime | None = None) -> tuple[list[str], list[str]]:
    """(problemas, resumo). Sem problemas, o lote esta aprovado."""
    agora = agora or datetime.now(timezone.utc)
    problemas, resumo = [], []

    for campo, rotulo in (("voltas_silver", "voltas na Silver"),
                          ("sessoes_silver", "sessoes na Silver"),
                          ("linhas_gold", "linhas na Gold")):
        a, d = antes[campo], depois[campo]
        resumo.append(f"{rotulo}: {a:,} -> {d:,} ({d - a:+,})")
        if d < a:
            problemas.append(f"{rotulo} diminuiu de {a:,} para {d:,}: o lote nao pode perder dado")

    ja_tinha = {c["session_key"] for c in antes["corridas"] if c["voltas"]}
    for c in depois["corridas"]:
        nome = f"{c['circuito']} {c['session_name']} ({c['session_key']})"
        chave = c["session_key"]
        if c["voltas"]:
            if chave not in ja_tinha:
                resumo.append(f"corrida nova: {nome}, {c['voltas']:,} voltas, {c['linhas_gold']:,} na Gold")
                if not c["linhas_gold"]:
                    # Corrida inteira de chuva existe, e a Gold so tem pneu
                    # seco: aviso, e nao reprovacao.
                    resumo.append(f"  aviso: nenhuma volta de {nome} entrou na Gold")
            if chave in fora and chave not in ja_tinha:
                problemas.append(f"{nome} deveria ter ficado de fora e entrou")
            continue
        if c["cancelada"] or datetime.fromisoformat(c["fim"]) > agora - CARENCIA:
            continue
        if chave in fora:
            resumo.append(f"deixada de fora, como pedido: {nome}")
        else:
            problemas.append(f"{nome} ja terminou e esta sem voltas: a ingestao nao trouxe")

    sumiram = ja_tinha - {c["session_key"] for c in depois["corridas"] if c["voltas"]}
    if sumiram:
        problemas.append(f"corridas que existiam e sumiram: {sorted(sumiram)}")
    return problemas, resumo


def main() -> None:
    foto = fotografar()
    print({k: v for k, v in foto.items() if k != "corridas"})
    for c in foto["corridas"]:
        print(f"{c['session_key']}  {c['fim'][:10]}  {c['circuito']:<22} {c['session_name']:<7} "
              f"voltas={c['voltas']:<5} gold={c['linhas_gold']:<5} {'cancelada' if c['cancelada'] else ''}")


if __name__ == "__main__":
    main()
