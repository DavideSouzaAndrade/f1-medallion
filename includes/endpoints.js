// Catalogo dos endpoints da OpenF1 que existem no bucket.
//
// Espelha ingestion/config.py. Se um endpoint entrar la, entra aqui tambem.
//
// escopo:
//   "ano"     -> um objeto por temporada, caminho so com year=
//                  openf1/sessions/year=2024/data.json.gz
//   "sessao"  -> um objeto por sessao, caminho com year= e session_key=
//                  openf1/laps/year=2024/session_key=9472/data.json.gz
//   "piloto"  -> um objeto por piloto por sessao, mesmas particoes
//                  openf1/car_data/year=2024/session_key=9472/driver_1.json.gz
//
// lote: true
//   Entra na DAG f1_lote: e o que a silver_sessoes, a silver_pilotos, a
//   silver_voltas e a gold_degradacao_pneu leem e que a ingestao semanal
//   atualiza (ondas 1 e 2). A telemetria (car_data, location) fica de fora:
//   sao 35 GiB por carga e o modelo de pneu nao a usa.
//
// recarregar: true
//   A Bronze recarrega a tabela inteira, em vez de so as sessoes que ainda
//   nao tem. E o caso de drivers: a OpenF1 publica a lista de pilotos de uma
//   sessao semanas antes de ela acontecer, e a lista muda depois. A carga por
//   sessao nova veria a sessao "ja carregada" e ficaria para sempre com a
//   lista antiga -- medido em 01/12/2026: 132 pilotos faltando e 44 sobrando
//   nas corridas depois de setembro, o GP de Kuala Lumpur inteiro sem nome de
//   piloto. A tabela tem ~10 mil linhas, entao recarregar custa centavos.
//
// As particoes Hive sao as mesmas para "sessao" e "piloto": o numero do
// piloto esta no nome do arquivo, nao no caminho de particao.

const ENDPOINTS = [
  { nome: "meetings",              escopo: "ano", lote: true },
  { nome: "sessions",              escopo: "ano", lote: true },
  { nome: "drivers",               escopo: "sessao", lote: true, recarregar: true },
  { nome: "laps",                  escopo: "sessao", lote: true },
  { nome: "stints",                escopo: "sessao", lote: true },
  { nome: "pit",                   escopo: "sessao", lote: true },
  { nome: "weather",               escopo: "sessao", lote: true },
  { nome: "position",              escopo: "sessao", lote: true },
  { nome: "race_control",          escopo: "sessao" },
  { nome: "session_result",        escopo: "sessao", lote: true },
  { nome: "intervals",             escopo: "sessao", lote: true },
  { nome: "starting_grid",         escopo: "sessao" },
  { nome: "team_radio",            escopo: "sessao" },
  { nome: "overtakes",             escopo: "sessao" },
  { nome: "championship_drivers",  escopo: "sessao" },
  { nome: "championship_teams",    escopo: "sessao" },
  { nome: "car_data",              escopo: "piloto" },
  { nome: "location",              escopo: "piloto" },
];

// Endpoints particionados apenas por ano sao listas que crescem a cada fim
// de semana: nao ha "sessao nova" a acrescentar, a propria lista muda. Por
// isso sao recarregados por inteiro, e nao incrementalmente.
const soAno = (ep) => ep.escopo === "ano";

// Tabela recarregada por inteiro a cada execucao, e nao por sessao nova.
const porInteiro = (ep) => soAno(ep) || ep.recarregar === true;

const raiz = (prefixo, endpoint) => `${prefixo}/${endpoint}`;

module.exports = { ENDPOINTS, soAno, porInteiro, raiz };
