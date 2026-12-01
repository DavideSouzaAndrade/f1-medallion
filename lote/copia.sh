#!/usr/bin/env bash
#
# Copia de seguranca do que o lote recria, antes de roda-lo (snapshots).
#
#   bash lote/copia.sh              # sufixo = data de hoje
#   bash lote/copia.sh 20261201     # sufixo escolhido
#
# Um snapshot guarda so o que mudar depois dele, entao custa quase nada, e se
# apaga sozinho em DIAS dias. Nunca sobrescreve: com o mesmo sufixo, falha.
#
# Para voltar atras:
#   CREATE OR REPLACE TABLE `f1_silver.silver_voltas`
#   CLONE `f1_silver.silver_voltas_antes_20261201`

set -euo pipefail

SUFIXO="${1:-$(date -u +%Y%m%d)}"
PROJECT_ID="${PROJECT_ID:-pdm-davi-2026}"
DIAS="${DIAS:-14}"

if [[ ! "${SUFIXO}" =~ ^[0-9a-z_]+$ || ! "${DIAS}" =~ ^[0-9]+$ ]]; then
  echo "ERRO: sufixo so com letras minusculas, numeros e _; DIAS so com numeros." >&2
  exit 1
fi

for TABELA in f1_bronze.bronze_drivers f1_silver.silver_sessoes f1_silver.silver_pilotos \
              f1_silver.silver_voltas f1_gold.gold_degradacao_pneu; do
  bq --project_id="${PROJECT_ID}" query --nouse_legacy_sql --quiet \
    "CREATE SNAPSHOT TABLE \`${PROJECT_ID}.${TABELA}_antes_${SUFIXO}\`
     CLONE \`${PROJECT_ID}.${TABELA}\`
     OPTIONS (expiration_timestamp = TIMESTAMP_ADD(CURRENT_TIMESTAMP(), INTERVAL ${DIAS} DAY))"
  echo ">> ${TABELA}_antes_${SUFIXO} (expira em ${DIAS} dias)"
done
