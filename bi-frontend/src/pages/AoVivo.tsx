import { useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Replay } from "../api";
import { limpa, semSaltos, torre } from "../analise";
import { Diferenca, Pneu, TagPiloto } from "../components/f1";
import { Cartao, Faixa, Kpi, SeloTreino, Tip, Vazio } from "../components/ui";
import { corEquipe, tracoPiloto } from "../equipes";
import { dominioRobusto, fmtHaData, fmtInt, fmtMs, fmtQuando, fmtVolta, marcasTempo } from "../format";
import { EstadoAoVivo, useApi, useRelogio } from "../hooks";

const SEM_DADOS_NOVOS_S = 60;
const MAX_DESTAQUES = 5;
const dominioTempo = [(min: number) => Math.floor(min - 1), (max: number) => Math.ceil(max + 1)] as [
  (min: number) => number, (max: number) => number];

export default function AoVivo({ vivo }: { vivo: EstadoAoVivo }) {
  const agora = useRelogio();
  const [replayEscolhido, setReplayEscolhido] = useState<string | null>(null);
  const [destaques, setDestaques] = useState<number[] | null>(null);

  const replays = useMemo(() => [...new Set(vivo.eventos.map((e) => e.replay_id))].reverse(), [vivo.eventos]);
  const replayId = replayEscolhido && replays.includes(replayEscolhido) ? replayEscolhido : replays[0] ?? null;
  const eventos = useMemo(() => vivo.eventos.filter((e) => e.replay_id === replayId), [vivo.eventos, replayId]);

  const pilotos = useMemo(() => [...new Map(eventos.map((e) =>
    [e.driver_number, { driver_number: e.driver_number, sigla: e.piloto, equipe: e.equipe ?? null }])).values()]
    .sort((a, b) => a.driver_number - b.driver_number), [eventos]);
  const linhasTorre = useMemo(() => torre(eventos), [eventos]);
  // Sem escolha, os três primeiros pela numeração: um padrão que não muda sozinho a cada volta.
  const emDestaque = destaques ?? pilotos.slice(0, 3).map((p) => p.driver_number);
  const alternar = (n: number) =>
    setDestaques(emDestaque.includes(n) ? emDestaque.filter((x) => x !== n) : [...emDestaque, n].slice(-MAX_DESTAQUES));

  const ritmo = useMemo(() => {
    const porVolta = new Map<number, Record<string, number | null> & { volta: number }>();
    for (const e of eventos) {
      const linha = porVolta.get(e.lap_number) ?? { volta: e.lap_number };
      linha[`d${e.driver_number}`] = limpa(e) ? e.duracao_s : null;
      porVolta.set(e.lap_number, linha);
    }
    return semSaltos([...porVolta.values()]) as Record<string, number | null>[];
  }, [eventos]);

  const escalaRitmo = useMemo(
    () => dominioRobusto(ritmo.flatMap((l) => Object.entries(l).filter(([k, v]) => k !== "volta" && v != null).map(([, v]) => v as number))),
    [ritmo]);

  // Contagens e total de voltas da corrida (Silver) vêm da API. Só atualiza enquanto há replay.
  const replaysApi = useApi<Replay[]>("/api/stream/replays", replayId ? {} : null, 5000);
  const meta = replaysApi.dados?.find((r) => r.replay_id === replayId);
  const totalVoltas = meta?.voltas_na_corrida ?? null;

  // O placar conta a execução inteira, não o buffer do SSE: o buffer guarda só as últimas
  // voltas (MAX_EVENTOS) e, ao abrir a aba, recebe só as mais recentes. Contar por ele fazia
  // o placar travar em 600 no meio da corrida. O max() cobre os até 5 s em que o SSE já
  // entregou voltas que a consulta de /replays ainda não viu.
  const recebidas = Math.max(meta?.eventos ?? 0, eventos.length);
  const aptos = Math.max(meta?.aptos_modelo ?? 0, eventos.filter((e) => e.apto_modelo).length);
  const comPrevisao = Math.max(meta?.com_predicao ?? 0, eventos.filter((e) => e.tempo_previsto_s != null).length);
  const progresso = totalVoltas ? Math.min(100, Math.round((100 * recebidas) / totalVoltas)) : null;

  const ultimo = eventos[eventos.length - 1];
  const latencias = eventos.map((e) => e.latencia_ms).filter((x): x is number => x != null).sort((a, b) => a - b);
  const mediana = latencias.length ? latencias[Math.floor(latencias.length / 2)] : null;
  // Medido pelo TS do evento, e nao por quando ele chegou nesta aba: o SSE
  // reenvia o buffer a cada reconexao, entao a chegada reinicia no F5.
  const ultimoTs = ultimo ? new Date(ultimo.ts_evento).getTime() : null;
  const parado = ultimoTs != null && (agora - ultimoTs) / 1000 > SEM_DADOS_NOVOS_S;

  // A execucao e um replay ou o feed de verdade? E ela ainda esta chegando?
  // Procedencia vem da linha; atividade a API deriva do relogio. Sem nenhuma volta,
  // nao ha execucao nenhuma: a tela nao pode dizer que algo esta em curso.
  const eReplay = (meta?.fonte ?? "replay") === "replay";
  const emCurso = eventos.length > 0 && (meta?.em_curso ?? !parado);

  // A ultima latencia NAO nula. As voltas que nunca receberam versao final
  // saem por ultimo e tem latencia nula de proposito (nao houve publish_time
  // para medir contra), entao a mais recente seria sempre "—".
  const ultimaLatencia = [...eventos].reverse().find((e) => e.latencia_ms != null)?.latencia_ms ?? null;

  return (
    <>
      {vivo.conexao === "fora" && (
        <Faixa tipo="erro">Sem conexão com a API de BI. Tentando reconectar a cada poucos segundos.</Faixa>
      )}
      {vivo.erroServidor && (
        <Faixa tipo="erro">A API está no ar, mas não conseguiu consultar o BigQuery agora. Tentando de novo.</Faixa>
      )}
      {emCurso && parado && vivo.conexao === "conectado" && (
        <Faixa tipo="aviso">
          Sem voltas novas {fmtHaData(ultimo?.ts_evento, agora)}. O gerador pode ter terminado ou o job do Dataflow estar parado.
        </Faixa>
      )}

      {eventos.length === 0 ? (
        <section className="cartao">
          {vivo.conexao === "conectado" ? (
            <Vazio titulo="Nenhum carro na pista agora">
              Não chegou nenhuma volta nas últimas 24 horas. Quando a DAG <code>f1_pipeline</code> disparar o gerador e o
              Dataflow começar a gravar, as voltas aparecem aqui sozinhas. As corridas anteriores estão em Previsto × Real.
            </Vazio>
          ) : (
            <Vazio titulo="Aguardando conexão com a API de BI">Assim que a conexão voltar, as voltas aparecem aqui.</Vazio>
          )}
        </section>
      ) : (
        <>
          {replays.length > 1 && (
            <div className="filtros">
              <label>
                Execução do gerador
                <select value={replayId ?? ""} onChange={(e) => setReplayEscolhido(e.target.value)}>
                  {replays.map((r) => <option key={r} value={r}>{r}</option>)}
                </select>
              </label>
            </div>
          )}

          {/* Procedência e atividade, lado a lado: um replay encerrado é dado
              histórico, e a tela não pode insinuar que está acontecendo. */}
          <section className="cabeca">
            <div>
              <h2>{meta?.nome_evento ?? ultimo?.circuito ?? "Corrida"}
                {meta?.volta_final ? <small> volta {meta.volta_atual} de {meta.volta_final}</small> : null}</h2>
              <p>
                {eReplay ? "Replay: corrida reproduzida a partir do histórico, não uma corrida acontecendo agora."
                         : "Feed ao vivo da OpenF1."}
                {!emCurso && " Esta execução terminou: o que você vê aqui é dado histórico."}
              </p>
            </div>
            <SeloTreino foraDoTreino={meta?.fora_do_treino} />
            <span className={`estado ${emCurso ? "ativo" : ""}`}><i />{eReplay ? "Replay" : "OpenF1"} {emCurso ? "em curso" : "encerrado"}</span>
          </section>

          {progresso !== null && totalVoltas && (
            <div className="progresso">
              <progress id="progresso-replay" aria-label="Progresso do replay" max={totalVoltas} value={Math.min(recebidas, totalVoltas)} />
            </div>
          )}

          <div className="kpis">
            <Kpi rotulo="Voltas recebidas" valor={fmtInt(recebidas)}
                 detalhe={totalVoltas ? `de ${fmtInt(totalVoltas)} da corrida (${progresso}%)` : replayId} />
            <Kpi rotulo="Última volta" valor={ultimo ? `${ultimo.piloto} · V${ultimo.lap_number}` : "—"}
                 detalhe={ultimo ? `chegou ${fmtHaData(ultimo.ts_evento, agora)}` : undefined} />
            <Kpi rotulo="Com previsão" valor={fmtInt(comPrevisao)} detalhe={`de ${fmtInt(aptos)} aptas ao modelo`} />
            <Kpi rotulo="Latência" valor={fmtMs(ultimaLatencia)} detalhe={`mediana ${fmtMs(mediana)}, até o BigQuery`} />
          </div>

          <div className="grade lateral">
            <Cartao titulo="Quem está pior que o previsto" sub="última volta de cada piloto; clique para destacar no gráfico">
              <table className="torre">
                <thead><tr><th>Piloto</th><th className="num">Volta</th><th>Pneu</th><th className="num">Tempo</th><th className="num">Real − previsto</th></tr></thead>
                <tbody>
                  {linhasTorre.map((l) => (
                    <tr key={l.driver_number} className={l.atras ? "atras" : undefined} aria-selected={emDestaque.includes(l.driver_number)} onClick={() => alternar(l.driver_number)}>
                      <td><button className="nu" aria-pressed={emDestaque.includes(l.driver_number)}>
                        <TagPiloto sigla={l.piloto} equipe={l.equipe} /></button></td>
                      <td className="num">{l.lap_number}</td>
                      <td><Pneu composto={l.composto} idade={l.idade_pneu} /></td>
                      <td className="num">{fmtVolta(l.duracao_s)}</td>
                      <td className="num"><Diferenca s={l.diferenca_s} /></td>
                    </tr>
                  ))}
                </tbody>
              </table>
              <div className="legenda">— é volta de box, incompleta ou aguardando previsão. Apagado: três ou mais voltas atrás. Ao lado do pneu, as voltas de uso.</div>
            </Cartao>

            <div className="grade">
              <Cartao titulo="Ritmo ao vivo" sub="tempo de cada volta; box e voltas muito lentas ficam fora da escala">
                <ResponsiveContainer width="100%" height={320}>
                  <LineChart data={ritmo} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
                    <CartesianGrid vertical={false} />
                    <XAxis dataKey="volta" tickLine={false} minTickGap={24} />
                    <YAxis domain={escalaRitmo ?? dominioTempo} ticks={marcasTempo(escalaRitmo)} allowDataOverflow tickFormatter={fmtVolta} width={72} tickLine={false} />
                    <Tooltip content={<Tip titulo={(l) => `Volta ${l}`} valor={(v) => fmtVolta(v as number)}
                                           somente={emDestaque.map((n) => `d${n}`)} />} />
                    {/* Pano de fundo primeiro, destaques por cima: 22 linhas coloridas não se leem. */}
                    {pilotos.filter((p) => !emDestaque.includes(p.driver_number)).map((p) => (
                      <Line key={p.driver_number} dataKey={`d${p.driver_number}`} name={p.sigla} stroke="var(--axis)" strokeOpacity={0.5}
                            strokeWidth={1} dot={false} activeDot={false} isAnimationActive={false} />
                    ))}
                    {pilotos.filter((p) => emDestaque.includes(p.driver_number)).map((p) => (
                      <Line key={p.driver_number} dataKey={`d${p.driver_number}`} name={p.sigla} stroke={corEquipe(p.equipe)} strokeWidth={2.5}
                            strokeDasharray={tracoPiloto(pilotos, p.driver_number)}
                            dot={false} activeDot={{ r: 5 }} isAnimationActive={false} />
                    ))}
                  </LineChart>
                </ResponsiveContainer>
                <div className="legenda">
                  {pilotos.filter((p) => emDestaque.includes(p.driver_number)).map((p) => (
                    <TagPiloto key={p.driver_number} sigla={p.sigla} equipe={p.equipe} tracejado={!!tracoPiloto(pilotos, p.driver_number)} />
                  ))}
                  <span><i style={{ background: "var(--axis)" }} />demais pilotos</span>
                </div>
              </Cartao>

              <Cartao titulo="Voltas chegando" sub="mais recente primeiro, como gravadas no BigQuery">
                <div className="tabela-rolagem">
                  <table>
                    <thead>
                      <tr>
                        <th>Hora</th><th>Piloto</th><th className="num">Volta</th><th>Pneu</th>
                        <th className="num">Tempo</th><th className="num">Previsto</th><th className="num">Latência</th>
                      </tr>
                    </thead>
                    <tbody>
                      {eventos.slice(-15).reverse().map((e, i) => (
                        <tr key={e.evento_id} className={i === 0 && vivo.ultimaVolta && agora - vivo.ultimaVolta < 2500 ? "nova" : ""}>
                          <td>{fmtQuando(e.ts_evento)}</td>
                          <td><TagPiloto sigla={e.piloto} equipe={e.equipe ?? null} /></td>
                          <td className="num">{e.lap_number}</td>
                          <td><Pneu composto={e.composto} /></td>
                          <td className="num">{fmtVolta(e.duracao_s)}</td>
                          <td className="num" title={e.modelo_versao ?? undefined}>
                            {e.tempo_previsto_s != null
                              ? fmtVolta(e.tempo_previsto_s)
                              : <span className="apagado">{e.apto_modelo ? "aguardando"
                                : e.eh_entrada_box || e.eh_saida_box ? "volta de box"
                                : e.duracao_s == null ? "volta incompleta"
                                : "fora do recorte"}</span>}
                          </td>
                          <td className="num">{fmtMs(e.latencia_ms)}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </Cartao>
            </div>
          </div>
        </>
      )}
    </>
  );
}
