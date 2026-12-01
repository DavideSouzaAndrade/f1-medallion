import { useMemo, useState } from "react";
import {
  CartesianGrid, Line, LineChart, ReferenceLine, ResponsiveContainer, Scatter, ScatterChart, Tooltip, XAxis, YAxis,
} from "recharts";
import { PrevistoReal as Dados, Replay } from "../api";
import { diferencas, ordenarRanking, semSaltos } from "../analise";
import { Diferenca, Ranking } from "../components/f1";
import { Cartao, Carga, Faixa, Kpi, Legenda, SeloOrigem, SeloTreino, Tip, Vazio } from "../components/ui";
import { completa, execucaoPadrao, rotuloExecucao } from "../execucoes";
import { dominioRobusto, escalaComum, fmtDec, fmtDif, fmtInt, fmtQuando, fmtVolta, marcasTempo } from "../format";
import { useApi } from "../hooks";

const dominio = [(min: number) => Math.floor(min - 1), (max: number) => Math.ceil(max + 1)] as [
  (min: number) => number, (max: number) => number];

export default function PrevistoReal() {
  const replays = useApi<Replay[]>("/api/stream/replays", {}, 15000);
  const [escolhido, setEscolhido] = useState<string | null>(null);   // escolha da pessoa no seletor
  // Sem escolha, a mais recente que esteja em curso ou completa (ver execucaoPadrao). Guarda a anterior
  // para não trocar de corrida sozinha; o ajuste durante a renderização é o padrão do React para isso.
  const [automatico, setAutomatico] = useState<string | undefined>();
  const padrao = execucaoPadrao(replays.dados ?? [], automatico);
  if (padrao !== automatico) setAutomatico(padrao);
  const replayId = escolhido ?? padrao;
  const meta = replays.dados?.find((r) => r.replay_id === replayId);
  const parcial = meta && !meta.em_curso && !completa(meta) ? meta : null;
  const completaRecente = replays.dados?.find(completa);

  // Só consulta depois de saber qual execução do gerador mostrar. O limite cobre uma corrida inteira
  // (a mais longa tem ~1.450 voltas): com menos, o gráfico do piloto perdia o começo da prova.
  const q = useApi<Dados>("/api/previsto-real", replays.dados ? { replay_id: replayId, limite: 2000 } : null, 5000);
  const [pilotoEscolhido, setPilotoEscolhido] = useState<string | null>(null);

  const pares = q.dados?.pares ?? [];
  const ranking = useMemo(() => ordenarRanking(q.dados?.por_piloto ?? diferencas(pares)), [q.dados]);   // eslint-disable-line react-hooks/exhaustive-deps
  const piloto = pilotoEscolhido && ranking.some((r) => r.piloto === pilotoEscolhido) ? pilotoEscolhido : ranking[0]?.piloto;
  const resumo = ranking.find((r) => r.piloto === piloto);

  // Real e previsto saem da MESMA linha do stream: a chave (corrida, piloto, volta) já os casa.
  const porVolta = useMemo(() => pares.filter((p) => p.piloto === piloto)
    .map((p) => ({ volta: p.lap_number, real: p.duracao_s, previsto: p.tempo_previsto_s }))
    .sort((a, b) => a.volta - b.volta), [pares, piloto]);
  const escalaPiloto = useMemo(() => dominioRobusto(porVolta.flatMap((l) => [l.real, l.previsto])), [porVolta]);
  const dispersao = useMemo(() => pares.map((p) => ({ real: p.duracao_s, previsto: p.tempo_previsto_s })), [pares]);
  const escala = useMemo(() => escalaComum(dispersao.flatMap((d) => [d.real, d.previsto])), [dispersao]);
  const faixas = useMemo(() => {
    const ext = (vs: number[]) => (vs.length ? `${fmtVolta(Math.min(...vs))} a ${fmtVolta(Math.max(...vs))}` : "—");
    return { real: ext(dispersao.map((d) => d.real)), previsto: ext(dispersao.map((d) => d.previsto)) };
  }, [dispersao]);

  return (
    <>
      <div className="filtros">
        <label>
          Execução do gerador
          <select value={replayId ?? ""} onChange={(e) => { setEscolhido(e.target.value); setPilotoEscolhido(null); }} disabled={!replays.dados?.length}>
            {(replays.dados ?? []).map((r) => (
              <option key={r.replay_id} value={r.replay_id}>{rotuloExecucao(r)}</option>
            ))}
          </select>
        </label>
      </div>

      {parcial && (
        <Faixa tipo="aviso">
          <span>
            Amostra pequena: esta execução tem {fmtInt(parcial.eventos)}
            {parcial.voltas_na_corrida ? <> de {fmtInt(parcial.voltas_na_corrida)}</> : null} voltas da corrida.
            Com poucas voltas as entradas do modelo quase não variam e a previsão sai quase constante.
            {completaRecente && <> A execução completa mais recente é <b>{completaRecente.replay_id}</b>.</>}
          </span>
        </Faixa>
      )}

      <Carga q={q} vazio={null} ehVazio={() => false}>
        {(d) => d.metricas.voltas === 0 ? (
          <section className="cartao">
            <Vazio titulo="Ainda não há previsões gravadas">
              O Dataflow ainda não está anexando a previsão do modelo às voltas (<code>tempo_previsto_s</code> vem nulo).
              {d.aguardando_predicao > 0 && <> Há <b>{fmtInt(d.aguardando_predicao)}</b> voltas aptas ao modelo esperando previsão.</>}
              {" "}Esta tela passa a mostrar previsto × real assim que a etapa de inferência estiver ligada.
            </Vazio>
          </section>
        ) : (
          <>
            <section className="cabeca">
              <div>
                <h2>{meta?.nome_evento ?? meta?.circuito ?? "Todas as execuções"}</h2>
                <p>{[meta?.circuito, meta ? (meta.em_curso ? "em curso" : `encerrado em ${fmtQuando(meta.ultimo_evento)}`) : null]
                  .filter(Boolean).join(" · ")}</p>
              </div>
              <SeloTreino foraDoTreino={meta?.fora_do_treino} />
              <SeloOrigem origem="stream" />
            </section>

            <div className="kpis">
              <Kpi rotulo="Erro médio por volta" valor={`${fmtDec(d.metricas.mae_s, 2)} s`}
                   detalhe={meta?.fora_do_treino ? "em corrida que o modelo não viu" : "distância entre previsto e real"} />
              <Kpi rotulo="Tendência" valor={fmtDif(d.metricas.vies_s == null ? null : -d.metricas.vies_s)}
                   detalhe={(d.metricas.vies_s ?? 0) > 0 ? "pilotos mais rápidos que o previsto" : "pilotos mais lentos que o previsto"} />
              <Kpi rotulo="Voltas comparadas" valor={fmtInt(d.metricas.voltas)} detalhe="com tempo real e previsão" />
              <Kpi rotulo="Aguardando previsão" valor={fmtInt(d.aguardando_predicao)} detalhe="voltas aptas sem previsão" />
            </div>

            <div className="grade lateral">
              <Cartao titulo="Quem está pior que o previsto" sub="média por volta na execução inteira; clique para ver o piloto"
                      tabela={{
                        colunas: [{ chave: "p", rotulo: "Piloto" }, { chave: "e", rotulo: "Equipe" },
                          { chave: "d", rotulo: "Real − previsto", numerica: true }, { chave: "m", rotulo: "Erro médio (s)", numerica: true },
                          { chave: "v", rotulo: "Voltas", numerica: true }],
                        linhas: ranking.map((r) => ({ p: r.piloto, e: r.equipe ?? "—", d: fmtDif(r.diferenca_media_s),
                          m: fmtDec(r.mae_s, 2), v: fmtInt(r.voltas) })),
                      }}>
                <Ranking linhas={ranking} escolhido={piloto} aoEscolher={setPilotoEscolhido} />
              </Cartao>

              <div className="grade">
                <Cartao titulo={`${piloto ?? ""}: real × previsto`} sub="volta a volta; muito lentas (safety car) saem da escala"
                        selo={resumo && <Diferenca s={resumo.diferenca_media_s} />}
                        tabela={{
                          colunas: [{ chave: "volta", rotulo: "Volta", numerica: true }, { chave: "real", rotulo: "Real", numerica: true },
                            { chave: "previsto", rotulo: "Previsto", numerica: true }, { chave: "dif", rotulo: "Real − previsto", numerica: true }],
                          linhas: porVolta.map((l) => ({ volta: l.volta, real: fmtVolta(l.real), previsto: fmtVolta(l.previsto),
                            dif: fmtDif(l.real - l.previsto) })),
                        }}>
                  <ResponsiveContainer width="100%" height={260}>
                    <LineChart data={semSaltos(porVolta)} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
                      <CartesianGrid vertical={false} />
                      <XAxis dataKey="volta" tickLine={false} minTickGap={24} />
                      <YAxis domain={escalaPiloto ?? dominio} ticks={marcasTempo(escalaPiloto)} allowDataOverflow tickFormatter={fmtVolta} width={72} tickLine={false} />
                      <Tooltip content={<Tip titulo={(l) => `Volta ${l}`} valor={(v) => fmtVolta(v as number)} />} />
                      <Line dataKey="real" name="Real" stroke="var(--ink)" strokeWidth={2} dot={false} activeDot={{ r: 5 }} isAnimationActive={false} />
                      <Line dataKey="previsto" name="Previsto" stroke="var(--stream)" strokeWidth={2} strokeDasharray="6 4"
                            dot={false} activeDot={{ r: 5 }} isAnimationActive={false} />
                    </LineChart>
                  </ResponsiveContainer>
                  <Legenda itens={[{ rotulo: "Real", cor: "var(--ink)" }, { rotulo: "Previsto (tracejado)", cor: "var(--stream)" }]} />
                </Cartao>

                <Cartao titulo="Todas as voltas" sub="mesma escala nos dois eixos: quanto mais perto da diagonal, melhor">
                  <ResponsiveContainer width="100%" height={300}>
                    <ScatterChart margin={{ top: 8, right: 12, bottom: 16, left: 0 }}>
                      <CartesianGrid />
                      <XAxis type="number" dataKey="real" name="Real" domain={escala?.dominio} ticks={escala?.ticks}
                             tickFormatter={fmtVolta}
                             label={{ value: "Real", position: "insideBottom", offset: -8, className: "recharts-text" }} />
                      <YAxis type="number" dataKey="previsto" name="Previsto" domain={escala?.dominio} ticks={escala?.ticks}
                             tickFormatter={fmtVolta} width={80}
                             label={{ value: "Previsto", angle: -90, position: "insideLeft", offset: 4, className: "recharts-text" }} />
                      {escala && (
                        <ReferenceLine segment={[{ x: escala.dominio[0], y: escala.dominio[0] }, { x: escala.dominio[1], y: escala.dominio[1] }]}
                                       stroke="var(--ink-2)" strokeDasharray="4 4" />
                      )}
                      <Tooltip content={<Tip titulo={() => "Volta"} valor={(v) => fmtVolta(v as number)} />} />
                      <Scatter data={dispersao} fill="var(--stream)" fillOpacity={0.45} isAnimationActive={false} />
                    </ScatterChart>
                  </ResponsiveContainer>
                  <div className="legenda">Tracejado: previsão perfeita · previsto de {faixas.previsto} · real de {faixas.real}</div>
                </Cartao>
              </div>
            </div>
          </>
        )}
      </Carga>
    </>
  );
}
