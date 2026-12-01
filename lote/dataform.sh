#!/usr/bin/env bash
#
# Roda uma camada do lote no Dataform, com as verificacoes de qualidade dela.
#
#   bash lote/dataform.sh bronze
#   SESSOES_FORA="11420 11428" bash lote/dataform.sh bronze
#
# A selecao e por tag (lote_bronze, lote_silver, lote_gold). As assertions
# herdam a tag da tabela, entao chave duplicada ou nulo onde nao pode fazem o
# comando falhar -- e a DAG para antes da camada seguinte.
#
# Nunca roda o Dataform inteiro: os modelos usam CREATE OR REPLACE MODEL, e
# uma carga de rotina trocaria o modelo do BigQuery ML sem ninguem decidir.

set -euo pipefail
cd "$(dirname "$0")/.."

CAMADA="${1:?uso: bash lote/dataform.sh <bronze|silver|gold>}"
PROJECT_ID="${PROJECT_ID:-pdm-davi-2026}"
SESSOES_FORA="${SESSOES_FORA:-}"
read -r -a DATAFORM <<< "${DATAFORM:-npx --yes @dataform/cli@3.0.0}"

case "${CAMADA}" in
  bronze|silver|gold) ;;
  *) echo "ERRO: camada deve ser bronze, silver ou gold, nao '${CAMADA}'." >&2; exit 1 ;;
esac

# O Dataform le projeto e regiao de um arquivo; a identidade vem do ambiente
# (gcloud na maquina local, servidor de metadados na VM). Sem chave em disco.
TEMP="$(mktemp -d)"
trap 'rm -rf "${TEMP}"' EXIT
CREDENCIAIS="${TEMP}/credenciais.json"
printf '{"projectId": "%s", "location": "US"}\n' "${PROJECT_ID}" > "${CREDENCIAIS}"

# Qualquer separador entra; "_" sai, porque a virgula separa variaveis.
FORA="$(grep -oE '[0-9]+' <<< "${SESSOES_FORA}" | paste -sd _ - || true)"
[[ -n "${FORA}" ]] && echo ">> deixando de fora as sessoes: ${FORA//_/ }"

# So o projeto Dataform, e nao o repositorio: o CLI copia a pasta inteira para
# compilar, e um .venv local (links para um Python que nao existe no container
# do Airflow) derruba a copia. Sao arquivos pequenos.
mkdir "${TEMP}/projeto"
cp -R workflow_settings.yaml definitions includes "${TEMP}/projeto/"
cd "${TEMP}/projeto"

"${DATAFORM[@]}" run . \
  --tags "lote_${CAMADA}" \
  --credentials "${CREDENCIAIS}" \
  --vars "sessoes_fora=${FORA}"
