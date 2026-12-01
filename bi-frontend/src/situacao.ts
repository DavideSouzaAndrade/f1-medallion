// Pipeline parado não é pipeline quebrado: com o streaming desligado, as checagens de frescor falham por
// definição, e a tela mostrava tudo vermelho só porque não havia corrida rodando.
import type { Replay, ResumoStream, StatusPipeline } from "./api";

export const NOME_CHECAGEM: Record<string, string> = {
  stream_recente: "Voltas chegando", latencia_p95: "Latência (p95)", dlq: "Rejeitados (DLQ)", predicoes: "Previsões",
};

export interface Situacao {
  tipo: "ok" | "espera" | "falha";
  texto: string;
  checagens: { nome: string; estado: string; detalhe: string }[];
}

/** Só a tela reinterpreta: a API continua respondendo falha, que é o que a DAG do Airflow precisa receber.
 *  Sem a lista de execuções não dá para afirmar que nada está rodando, então a falha fica como falha. */
export function situacao(st: StatusPipeline, replays: Replay[] | null,
                         resumo: Pick<ResumoStream, "latencia_p95_ms"> | null): Situacao {
  // Latência só conta como "parado" quando não há nada para medir. Alta nas últimas 24 h é falha mesmo.
  const deFrescor = resumo && resumo.latencia_p95_ms == null ? ["stream_recente", "latencia_p95"] : ["stream_recente"];
  const falhas = st.checagens.filter((c) => c.estado === "falha").map((c) => c.nome);
  const nadaRodando = replays !== null && !replays.some((r) => r.em_curso);
  const parado = falhas.includes("stream_recente") && nadaRodando && falhas.every((n) => deFrescor.includes(n));
  if (parado)
    return { tipo: "espera", texto: "Nenhuma corrida em execução",
             checagens: st.checagens.map((c) => (deFrescor.includes(c.nome) && c.estado === "falha" ? { ...c, estado: "parado" } : c)) };
  return { tipo: st.status === "ok" ? "ok" : "falha", checagens: st.checagens,
           texto: st.status === "ok" ? "Pipeline saudável" : "Pipeline com falha" };
}
