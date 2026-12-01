#!/usr/bin/env bash
#
# Ingere as sessoes novas de uma onda: OpenF1 -> Cloud Storage.
#
#   bash lote/ingerir.sh 1                      # desde a marca d'agua
#   DESDE=2026-09-07 bash lote/ingerir.sh 2     # desde uma data
#
# Por que --refetch, se a ingestao ja sabe pular o que existe
# -----------------------------------------------------------
# A carga de 07/09 consultou tambem as sessoes que ainda nao tinham
# acontecido, e a resposta vazia virou um arquivo de zero linhas (20 bytes),
# que e o checkpoint. Sem --refetch a ingestao incremental encontra esse
# arquivo, conclui que a sessao ja foi ingerida, pula, e AINDA avanca a marca
# d'agua: a corrida se perde em silencio. Com --refetch as sessoes depois da
# marca sao buscadas de novo, e so elas.
#
# Por que exigir a marca ou uma data
# ----------------------------------
# Sem nenhuma das duas, "depois da marca" vira "desde sempre", e o --refetch
# rebaixaria as ~500 sessoes do historico.

set -euo pipefail

ONDA="${1:?uso: bash lote/ingerir.sh <onda>}"
PROJECT_ID="${PROJECT_ID:-pdm-davi-2026}"
REGIAO="${REGIAO:-us-central1}"
BUCKET="${BUCKET:-f1-raw-pdm-davi-2026}"
JOB="${JOB:-f1-ingestao}"
ANO="${ANO:-$(date -u +%Y)}"
DESDE="${DESDE:-}"

# So as ondas do lote. As de telemetria levam horas e nao entram aqui.
case "${ONDA}" in
  1|2) ;;
  *) echo "ERRO: o lote usa so as ondas 1 e 2, nao '${ONDA}'." >&2; exit 1 ;;
esac

if [[ -n "${DESDE}" && ! "${DESDE}" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ ]]; then
  echo "ERRO: DESDE deve ser AAAA-MM-DD, nao '${DESDE}'." >&2
  exit 1
fi

ARGS="--wave,${ONDA},--years,${ANO},--incremental,--refetch"

if [[ -n "${DESDE}" ]]; then
  echo ">> onda ${ONDA}: sessoes depois de ${DESDE}"
  ARGS="${ARGS},--since,${DESDE}"
else
  MARCA=$(gcloud storage cat "gs://${BUCKET}/openf1/_state/watermark.json" 2>/dev/null \
    | python3 -c "import json,sys; print(json.load(sys.stdin)['ondas'].get('${ONDA}', {}).get('ate', ''))" \
    2>/dev/null || true)
  if [[ -z "${MARCA}" ]]; then
    echo "ERRO: a onda ${ONDA} nao tem marca d'agua. Informe DESDE=AAAA-MM-DD;" >&2
    echo "sem ela o --refetch rebaixaria o historico inteiro." >&2
    exit 1
  fi
  echo ">> onda ${ONDA}: sessoes depois da marca d'agua (${MARCA})"
fi

# O limite da OpenF1 (25 requisicoes/min) domina o tempo: ~8 requisicoes por
# sessao. O job sai com sucesso mesmo se a OpenF1 bloquear o acesso (401,
# durante sessao ao vivo): quem percebe e a conferencia no fim da DAG.
gcloud run jobs execute "${JOB}" \
  --project="${PROJECT_ID}" \
  --region="${REGIAO}" \
  --args="${ARGS}" \
  --wait
