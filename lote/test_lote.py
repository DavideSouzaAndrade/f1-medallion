"""Verificacoes do lote, sem tocar no BigQuery, no Cloud Storage nem no Cloud Run.

    python lote/test_lote.py

Precisa de Node (npx) para compilar o Dataform; sem ele, essas verificacoes
sao puladas e o resto roda. O gcloud dos scripts e substituido por um falso,
que so registra como foi chamado. Sai com codigo 1 se algo falhar.
"""
import json, os, shutil, subprocess, sys, tempfile
from datetime import datetime, timezone
from pathlib import Path

AQUI = Path(__file__).resolve().parent
RAIZ = AQUI.parent
sys.path.insert(0, str(AQUI))
from conferencia import julgar, ler_sessoes

falhas = []


def conferir(condicao, descricao):
    print(("ok    " if condicao else "FALHA ") + descricao)
    if not condicao:
        falhas.append(descricao)


# --- conferencia ---------------------------------------------------------------
AGORA = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def corrida(chave, voltas, fim="2026-11-22T06:00:00+00:00", cancelada=False, gold=None):
    return {"session_key": chave, "circuito": f"C{chave}", "session_name": "Race", "fim": fim,
            "cancelada": cancelada, "voltas": voltas, "linhas_gold": voltas if gold is None else gold}


def foto(*corridas, silver=1000, gold=500, sessoes=10):
    return {"voltas_silver": silver, "linhas_gold": gold, "sessoes_silver": sessoes, "corridas": list(corridas)}


def problemas(antes, depois, fora=()):
    return julgar(antes, depois, set(fora), AGORA)[0]


base = foto(corrida(1, 900), corrida(2, 0))
conferir(problemas(base, foto(corrida(1, 900), corrida(2, 1100), silver=2100, gold=1400, sessoes=11)) == [],
         "corrida nova que entrou: aprovado")
conferir(any("corrida nova: C2" in r for r in julgar(base, foto(corrida(1, 900), corrida(2, 1100)), set(), AGORA)[1]),
         "o resumo diz qual corrida entrou")
conferir(len(problemas(base, base)) == 1, "corrida terminada e sem voltas reprova (ingestao bloqueada, arquivo vazio)")
conferir(problemas(base, base, fora=[2]) == [], "a mesma corrida deixada de fora de proposito: aprovado")
conferir(len(problemas(base, foto(corrida(1, 900), corrida(2, 50)), fora=[2])) == 1,
         "corrida que deveria ficar de fora e entrou reprova")
ja = foto(corrida(1, 900), corrida(2, 1100))
conferir(problemas(ja, ja, fora=[2]) == [], "deixar de fora uma corrida ja carregada nao reprova: o filtro nao apaga")
conferir(problemas(ja, ja) == [], "rodar de novo sem nada novo: aprovado")
conferir(problemas(foto(corrida(1, 0, cancelada=True)), foto(corrida(1, 0, cancelada=True))) == [],
         "corrida cancelada nao e cobrada")
ontem = foto(corrida(1, 0, fim="2026-11-30T18:00:00+00:00"))
conferir(problemas(ontem, ontem) == [], "corrida dentro da carencia ainda nao e cobrada")
futura = foto(corrida(1, 0, fim="2026-12-06T15:00:00+00:00"))
conferir(problemas(futura, futura) == [], "corrida futura nao e cobrada")
conferir(len(problemas(ja, foto(corrida(1, 900), corrida(2, 1100), silver=999))) == 1, "perder voltas da Silver reprova")
conferir(len(problemas(ja, foto(corrida(1, 900), corrida(2, 1100), gold=499))) == 1, "perder linhas da Gold reprova")
conferir(any("sumiram" in p for p in problemas(ja, foto(corrida(1, 900)))), "corrida que sumiu reprova")
chuva = foto(corrida(1, 900), corrida(2, 1100, gold=0))
conferir(problemas(base, chuva) == [], "corrida toda de chuva, sem linha na Gold, so avisa")
conferir(ler_sessoes("11420, 11428") == ler_sessoes("11420_11428") == {11420, 11428}, "sessoes_fora aceita qualquer separador")
conferir(ler_sessoes("") == ler_sessoes(None) == set(), "sessoes_fora vazia")

# --- scripts, com gcloud e dataform falsos ------------------------------------------
tmp = Path(tempfile.mkdtemp())
MARCA = {"ondas": {"2": {"ate": "2026-11-22T06:00:00+00:00"}}}
(tmp / "gcloud").write_text(f"""#!/usr/bin/env bash
echo "$@" >> {tmp}/chamadas
if [[ "$1 $2" == "storage cat" ]]; then [[ -n "$SEM_MARCA" ]] && exit 1; echo '{json.dumps(MARCA)}'; fi
""")
(tmp / "dataform").write_text(f"""#!/usr/bin/env bash
echo "PASTA=$(ls | xargs)" >> {tmp}/chamadas
echo "$@" >> {tmp}/chamadas
""")
for f in ("gcloud", "dataform"):
    (tmp / f).chmod(0o755)


def rodar(script, *args, **ambiente):
    (tmp / "chamadas").write_text("")
    env = {**os.environ, "PATH": f"{tmp}:{os.environ['PATH']}", "DATAFORM": "dataform", "ANO": "2026",
           "DESDE": "", "SESSOES_FORA": "", "SEM_MARCA": "", **ambiente}
    r = subprocess.run(["bash", str(AQUI / script), *args], env=env, capture_output=True, text=True)
    return r.returncode, (tmp / "chamadas").read_text()


codigo, chamadas = rodar("ingerir.sh", "2", DESDE="2026-09-07")
conferir(codigo == 0 and "--args=--wave,2,--years,2026,--incremental,--refetch,--since,2026-09-07" in chamadas,
         "ingerir com data: incremental, refetch e since")
codigo, chamadas = rodar("ingerir.sh", "2")
conferir(codigo == 0 and "--refetch" in chamadas and "--since" not in chamadas, "ingerir sem data usa a marca d'agua")
codigo, chamadas = rodar("ingerir.sh", "1")
conferir(codigo != 0 and "execute" not in chamadas, "onda sem marca e sem data: recusa, em vez de rebaixar o historico")
codigo, chamadas = rodar("ingerir.sh", "2", SEM_MARCA="1")
conferir(codigo != 0 and "execute" not in chamadas, "arquivo da marca ausente: recusa")
conferir(rodar("ingerir.sh", "3", DESDE="2026-09-07")[0] != 0, "onda de telemetria e recusada")
conferir(rodar("ingerir.sh", "2", DESDE="07/09/2026")[0] != 0, "data fora do formato e recusada")
codigo, chamadas = rodar("ingerir.sh", "2", DESDE="2026-09-07; rm -rf /")
conferir(codigo != 0 and chamadas == "", "data com comando embutido e recusada antes de qualquer chamada")

codigo, chamadas = rodar("dataform.sh", "bronze", SESSOES_FORA="11420, 11428")
conferir(codigo == 0 and "--tags lote_bronze" in chamadas and "sessoes_fora=11420_11428" in chamadas,
         "dataform recebe a tag da camada e as sessoes de fora")
codigo, chamadas = rodar("dataform.sh", "silver")
conferir(codigo == 0 and chamadas.rstrip(" ").endswith("sessoes_fora=\n"), "sem sessoes de fora, variavel vazia")
conferir("PASTA=definitions includes workflow_settings.yaml\n" in chamadas,
         "o dataform recebe so o projeto dele, sem .venv nem node_modules")
conferir("$(" not in rodar("dataform.sh", "bronze", SESSOES_FORA="1$(touch x)2")[1], "so digitos chegam ao dataform")
conferir(rodar("dataform.sh", "ml")[0] != 0, "camada ml e recusada: o lote nao retreina")
conferir(rodar("dataform.sh")[0] != 0, "sem camada, recusa")
shutil.rmtree(tmp)


# --- selecao do Dataform ------------------------------------------------------------
def compilar(*extra):
    r = subprocess.run(["npx", "--yes", "@dataform/cli@3.0.0", "compile", "--json", *extra],
                       cwd=RAIZ, capture_output=True, text=True)
    return json.loads(r.stdout)


if shutil.which("npx"):
    grafo, com_fora = compilar(), compilar("--vars=sessoes_fora=11420_11428")

    def com_tag(tag, tipos=("tables", "operations")):
        return {a["target"]["name"] for t in tipos for a in grafo.get(t, []) if tag in a.get("tags", [])}

    conferir(com_tag("lote_bronze") == {f"bronze_{n}" for n in (
        "meetings", "sessions", "drivers", "laps", "stints", "pit", "weather", "position", "session_result", "intervals")},
        "Bronze do lote: so o que a Silver usa, sem telemetria")
    conferir(com_tag("lote_silver") == {"silver_sessoes", "silver_pilotos", "silver_voltas"}, "Silver do lote")
    conferir(com_tag("lote_gold") == {"gold_degradacao_pneu"}, "Gold do lote")
    do_lote = com_tag("lote_bronze") | com_tag("lote_silver") | com_tag("lote_gold")
    conferir(not any("modelo" in n for n in do_lote), "nenhum modelo entra no lote")
    for tag, minimo in (("lote_bronze", 10), ("lote_silver", 6), ("lote_gold", 1)):
        conferir(len(com_tag(tag, ("assertions",))) >= minimo, f"as assertions herdam a tag {tag}")

    def sql(g, nome):
        a = next(a for a in g["tables"] if a["target"]["name"] == nome)
        return (a.get("query") or "") + (a.get("incrementalQuery") or "")

    conferir("NOT IN" not in sql(grafo, "bronze_laps"), "por padrao nenhuma sessao fica de fora")
    conferir(sql(com_fora, "bronze_laps").count("session_key NOT IN (11420, 11428)") == 2,
             "sessoes_fora filtra na carga inteira e na incremental")
    conferir("NOT IN" not in sql(com_fora, "bronze_sessions"), "as listas de temporada nao sao filtradas")

    def tipo(nome):
        return next(a for a in grafo["tables"] if a["target"]["name"] == nome)["type"]

    conferir(tipo("bronze_drivers") == "table" and "NOT EXISTS" not in sql(grafo, "bronze_drivers"),
             "drivers e recarregada por inteiro: a lista da sessao muda depois de publicada")
    conferir("NOT IN" not in sql(com_fora, "bronze_drivers"), "e por isso nao e filtrada: o filtro apagaria a sessao")
    conferir("session_key" in sql(grafo, "bronze_drivers"), "drivers continua com a coluna session_key")
    for n in ("laps", "stints", "pit", "weather", "position", "session_result", "intervals"):
        conferir(tipo(f"bronze_{n}") == "incremental" and "NOT EXISTS" in sql(grafo, f"bronze_{n}"), f"{n} segue incremental")
else:
    print("aviso: npx ausente; as verificacoes do Dataform foram puladas")

print()
if falhas:
    print(f"{len(falhas)} falha(s)")
    sys.exit(1)
print("tudo certo")
