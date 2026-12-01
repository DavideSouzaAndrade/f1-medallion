"""Configuração da API de BI, toda por variável de ambiente (padrões servem para dev local)."""
import os

PROJECT = os.getenv("GCP_PROJECT", "pdm-davi-2026")
LOCATION = os.getenv("BQ_LOCATION", "US")          # mesmo valor do workflow_settings.yaml

# MOCK=1 troca o BigQuery por dados simulados: front e demo funcionam sem GCP.
MOCK = os.getenv("MOCK", "0") == "1"

# Teto de bytes lidos por consulta: um filtro esquecido não vira conta alta.
BQ_MAX_BYTES = int(os.getenv("BQ_MAX_BYTES", str(10 * 1024**3)))

# Cache das consultas históricas (o que muda devagar). O stream nunca passa por ele.
CACHE_S = int(os.getenv("CACHE_S", "60"))

# Intervalo da consulta que alimenta o SSE. Uma só, compartilhada por todos os clientes.
STREAM_POLL_S = float(os.getenv("STREAM_POLL_S", "3"))
STREAM_BUFFER = int(os.getenv("STREAM_BUFFER", "200"))   # eventos entregues a quem acabou de conectar

# Quanto tempo sem evento novo até uma execução deixar de estar "em curso".
#
# Isto é o que separa "acontecendo agora" de "dado histórico", e é DERIVADO,
# não armazenado: uma volta gravada às 23:00 estava em curso às 23:00 e é
# histórico às 23:10, sem que nada nela mude. Guardar isso numa coluna
# exigiria reescrever linhas com o passar do tempo.
#
# 120 s cobre uma pausa do replay (o gerador limita a espera entre mensagens
# a 2 s, mas o Dataflow tem carência e o BigQuery tem latência de inserção)
# sem deixar uma execução encerrada parecendo viva por muito tempo.
EM_CURSO_S = int(os.getenv("EM_CURSO_S", "120"))

# Quando o modelo em produção foi treinado. Corrida posterior a esta data não estava no treino: é a
# única em que o erro mostrado na tela mede previsão de verdade, e o front avisa qual é o caso.
# Se um modelo novo for promovido, esta data muda junto.
MODELO_TREINADO_EM = os.getenv("MODELO_TREINADO_EM", "2026-09-11")

CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "http://localhost:5173").split(",") if o.strip()]

# Dataset.tabela, como nos .sqlx do Dataform.
T_SESSOES = "f1_silver.silver_sessoes"
T_PILOTOS = "f1_silver.silver_pilotos"
T_SILVER_VOLTAS = "f1_silver.silver_voltas"
T_UNIFICADA = "f1_silver.vw_voltas_unificada"
T_GOLD_PNEU = "f1_gold.gold_degradacao_pneu"
T_STREAM = "f1_stream.voltas"
T_DLQ = "f1_stream.voltas_dlq"
