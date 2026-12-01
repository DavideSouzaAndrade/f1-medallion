import { useEffect, useMemo, useState } from "react";
import { CartesianGrid, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";
import { Piloto, PontoDegradacao, Sessao, Volta } from "../api";
import { estrategias, limpa, porMelhorVolta, semSaltos } from "../analise";
import { GraficoEstrategia, Pneu, TagPiloto } from "../components/f1";
import { Cartao, Carga, Kpi, SeloOrigem, Tip, Vazio } from "../components/ui";
import { corEquipe, tracoPiloto } from "../equipes";
import { COMPOSTOS, corComposto, dominioRobusto, fmtData, fmtInt, fmtVolta, marcasTempo, nomeComposto, rotuloPiloto } from "../format";
import { useApi } from "../hooks";

const MAX_PILOTOS = 5;
const dominioTempo = [(min: number) => Math.floor(min - 1), (max: number) => Math.ceil(max + 1)] as [
  (min: number) => number, (max: number) => number];

export default function Historico() {
  const sessoes = useApi<Sessao[]>("/api/sessoes", {}, 60000);   // corrida nova na Silver aparece sem recarregar a página
  const [escolhida, setEscolhida] = useState<number | null>(null);
  const [todas, setTodas] = useState(false);                     // false = só corridas e sprints
  const [pilotosEscolhidos, setPilotosEscolhidos] = useState<number[] | null>(null);   // null = os 3 mais rápidos

  const lista = useMemo(() => (sessoes.dados ?? []).filter((s) => todas || s.eh_corrida), [sessoes.dados, todas]);
  const sessao = escolhida ?? lista[0]?.session_key ?? null;
  const info = (sessoes.dados ?? []).find((s) => s.session_key === sessao);
  const anos = useMemo(() => [...new Set(lista.map((s) => s.year))].sort((a, b) => b - a), [lista]);
  useEffect(() => setPilotosEscolhidos(null), [sessao]);

  const pilotos = useApi<Piloto[]>(sessao ? `/api/sessoes/${sessao}/pilotos` : "/api/sessoes", sessao ? {} : null);
  const voltas = useApi<Volta[]>("/api/voltas", sessao ? { session_key: sessao, origem: "batch" } : null);
  const degradacao = useApi<PontoDegradacao[]>("/api/degradacao", sessao ? { session_key: sessao } : null);

  const listaPilotos = pilotos.dados ?? [];
  const todasVoltas = voltas.dados ?? [];
  const ranking = useMemo(() => porMelhorVolta(todasVoltas), [todasVoltas]);
  const ativos = pilotosEscolhidos ?? ranking.slice(0, 3);
  const piloto = (n: number) => listaPilotos.find((p) => p.driver_number === n);
  const nome = (n: number) => rotuloPiloto(piloto(n)?.sigla ?? null, n);
  const cor = (n: number) => corEquipe(piloto(n)?.equipe);

  const alternar = (n: number) =>
    setPilotosEscolhidos(ativos.includes(n) ? ativos.filter((x) => x !== n) : [...ativos, n].slice(-MAX_PILOTOS));

  // Uma linha por volta, uma coluna por piloto. Voltas de box ficam de fora (buraco na linha):
  // são 15–20 s mais lentas e esmagariam a escala.
  const ritmo = useMemo(() => {
    const porVolta = new Map<number, Record<string, number | null> & { volta: number }>();
    for (const v of todasVoltas) {
      if (!ativos.includes(v.driver_number)) continue;
      const linha = porVolta.get(v.lap_number) ?? { volta: v.lap_number };
      linha[`d${v.driver_number}`] = limpa(v) ? v.duracao_s : null;
      porVolta.set(v.lap_number, linha);
    }
    return semSaltos([...porVolta.values()]) as Record<string, number | null>[];
  }, [todasVoltas, ativos.join(",")]);   // eslint-disable-line react-hooks/exhaustive-deps

  const escalaRitmo = useMemo(
    () => dominioRobusto(ritmo.flatMap((l) => Object.entries(l).filter(([k, v]) => k !== "volta" && v != null).map(([, v]) => v as number))),
    [ritmo]);

  const curva = useMemo(() => {
    const porIdade = new Map<number, Record<string, number>>();
    for (const p of degradacao.dados ?? []) {
      const linha = porIdade.get(p.idade_pneu) ?? { idade: p.idade_pneu };
      linha[p.composto] = p.tempo_medio_s;
      porIdade.set(p.idade_pneu, linha);
    }
    return [...porIdade.values()].sort((a, b) => a.idade - b.idade);
  }, [degradacao.dados]);
  const escalaCurva = useMemo(() => dominioRobusto((degradacao.dados ?? []).map((p) => p.tempo_medio_s)), [degradacao.dados]);
  const compostosNaCurva = COMPOSTOS.filter((c) => curva.some((l) => l[c] != null));

  const melhor = useMemo(() => {
    const limpas = todasVoltas.filter(limpa);
    return limpas.length ? limpas.reduce((a, b) => (b.duracao_s! < a.duracao_s! ? b : a)) : null;
  }, [todasVoltas]);

  const planos = useMemo(() => estrategias(todasVoltas), [todasVoltas]);
  const trocas = planos.reduce((s, p) => s + Math.max(0, p.trechos.length - 1), 0);
  const voltasDaProva = Math.max(0, ...planos.map((p) => p.voltas));

  return (
    <>
      <div className="filtros">
        <label>
          {todas ? "Sessão" : "Corrida"}
          <select value={sessao ?? ""} onChange={(e) => setEscolhida(Number(e.target.value))} disabled={!lista.length}>
            {anos.map((ano) => (
              <optgroup key={ano} label={String(ano)}>
                {lista.filter((s) => s.year === ano).map((s) => (
                  <option key={s.session_key} value={s.session_key}>
                    {s.nome_evento ?? s.circuito}{s.session_name === "Race" ? "" : ` · ${s.session_name}`} ({s.year})
                  </option>
                ))}
              </optgroup>
            ))}
          </select>
        </label>
        <label className="marcar">
          <input type="checkbox" checked={todas} onChange={(e) => { setTodas(e.target.checked); if (!e.target.checked) setEscolhida(null); }} />
          Incluir treinos e classificação
        </label>
      </div>

      <Carga q={sessoes} vazio={<Vazio titulo="Nenhuma corrida com dados">A Silver não tem sessões com voltas registradas.</Vazio>}>
        {() => (
          <>
            <section className="cabeca">
              <div>
                <h2>{info?.nome_evento ?? info?.circuito ?? "—"}</h2>
                <p>{[info?.circuito, info?.pais, fmtData(info?.data_inicio_agendada),
                     info?.session_name !== "Race" ? info?.session_name : null].filter(Boolean).join(" · ")}</p>
              </div>
              <SeloOrigem origem="batch" />
            </section>

            <div className="kpis">
              <Kpi rotulo="Melhor volta" valor={fmtVolta(melhor?.duracao_s)}
                   detalhe={melhor ? <>{nome(melhor.driver_number)} · volta {melhor.lap_number} · {nomeComposto(melhor.composto).toLowerCase()}</> : "—"} />
              <Kpi rotulo="Voltas da prova" valor={voltasDaProva ? fmtInt(voltasDaProva) : "—"} detalhe={`${fmtInt(todasVoltas.length)} somando os pilotos`} />
              <Kpi rotulo="Pilotos" valor={fmtInt(listaPilotos.length)} detalhe={`${new Set(listaPilotos.map((p) => p.equipe)).size} equipes`} />
              <Kpi rotulo="Trocas de pneu" valor={voltas.dados ? fmtInt(trocas) : "—"} detalhe="em toda a prova" />
            </div>

            <div className="grade">
              <Cartao titulo="Ritmo por volta" sub="voltas de box omitidas; as muito lentas (chuva, safety car) saem da escala"
                      tabela={{
                        colunas: [{ chave: "volta", rotulo: "Volta", numerica: true },
                          ...ativos.map((n) => ({ chave: `d${n}`, rotulo: nome(n), numerica: true }))],
                        linhas: ritmo.map((l) => Object.fromEntries(Object.entries(l).map(([k, v]) =>
                          [k, k === "volta" ? v : fmtVolta(v as number | null)]))),
                      }}>
                <div className="chips" aria-label={`Pilotos no gráfico (até ${MAX_PILOTOS})`}>
                  {[...listaPilotos].sort((a, b) => (a.equipe ?? "").localeCompare(b.equipe ?? "") || a.driver_number - b.driver_number).map((p) => (
                    <button key={p.driver_number} className="chip" aria-pressed={ativos.includes(p.driver_number)}
                            onClick={() => alternar(p.driver_number)} title={[p.nome_completo, p.equipe].filter(Boolean).join(" · ")}>
                      <TagPiloto sigla={rotuloPiloto(p.sigla, p.driver_number)} equipe={p.equipe}
                                 tracejado={!!tracoPiloto(listaPilotos, p.driver_number)} />
                    </button>
                  ))}
                </div>
                <Carga q={voltas} vazio={<Vazio titulo="Sem voltas para esta corrida" />}>
                  {() => ativos.length === 0 ? <Vazio titulo="Escolha ao menos um piloto acima" /> : (
                    <ResponsiveContainer width="100%" height={300}>
                      <LineChart data={ritmo} margin={{ top: 8, right: 12, bottom: 0, left: 0 }}>
                        <CartesianGrid vertical={false} />
                        <XAxis dataKey="volta" tickLine={false} minTickGap={24} />
                        <YAxis domain={escalaRitmo ?? dominioTempo} ticks={marcasTempo(escalaRitmo)} allowDataOverflow tickFormatter={fmtVolta} width={72} tickLine={false} />
                        <Tooltip content={<Tip titulo={(l) => `Volta ${l}`} valor={(v) => fmtVolta(v as number)} />} />
                        {ativos.map((n) => (
                          <Line key={n} dataKey={`d${n}`} name={nome(n)} stroke={cor(n)} strokeWidth={2}
                                strokeDasharray={tracoPiloto(listaPilotos, n)}
                                dot={false} activeDot={{ r: 5 }} connectNulls={false} isAnimationActive={false} />
                        ))}
                      </LineChart>
                    </ResponsiveContainer>
                  )}
                </Carga>
              </Cartao>

              <div className="grade dois">
                <Cartao titulo="Estratégia de pneus" sub="um bloco por jogo de pneu, por volta"
                        tabela={{
                          colunas: [{ chave: "p", rotulo: "Piloto" }, { chave: "t", rotulo: "Jogos de pneu (voltas)" }],
                          linhas: planos.map((l) => ({ p: nome(l.driver_number),
                            t: l.trechos.map((t) => `${nomeComposto(t.composto)} ${t.de}–${t.ate}`).join(" · ") })),
                        }}>
                  <Carga q={voltas} vazio={<Vazio titulo="Sem voltas para esta corrida" />}>
                    {() => (
                      <>
                        <GraficoEstrategia linhas={planos} piloto={(n) => ({ sigla: nome(n), equipe: piloto(n)?.equipe ?? null })} />
                        <div className="legenda">
                          {["SOFT", "MEDIUM", "HARD", "INTERMEDIATE", "WET"]
                            .filter((c) => planos.some((p) => p.trechos.some((t) => t.composto === c)))
                            .map((c) => <span key={c}><Pneu composto={c} />{nomeComposto(c)}</span>)}
                        </div>
                      </>
                    )}
                  </Carga>
                </Cartao>

                <Cartao titulo="Degradação do pneu" sub="tempo médio da volta por idade do pneu (Gold)"
                        tabela={{
                          colunas: [{ chave: "idade", rotulo: "Idade (voltas)", numerica: true },
                            ...compostosNaCurva.map((c) => ({ chave: c, rotulo: nomeComposto(c), numerica: true }))],
                          linhas: curva.map((l) => Object.fromEntries(Object.entries(l).map(([k, v]) =>
                            [k, k === "idade" ? v : fmtVolta(v)]))),
                        }}>
                  <Carga q={degradacao} vazio={<Vazio titulo="Sem dados de degradação">A Gold só tem voltas limpas de corrida, com pneu de pista seca.</Vazio>}>
                    {() => (
                      <>
                        <ResponsiveContainer width="100%" height={360}>
                          <LineChart data={curva} margin={{ top: 8, right: 12, bottom: 16, left: 0 }}>
                            <CartesianGrid vertical={false} />
                            <XAxis dataKey="idade" tickLine={false} minTickGap={24}
                                   label={{ value: "voltas de uso do pneu", position: "insideBottom", offset: -8, className: "recharts-text" }} />
                            <YAxis domain={escalaCurva ?? dominioTempo} ticks={marcasTempo(escalaCurva)} allowDataOverflow tickFormatter={fmtVolta} width={72} tickLine={false} />
                            <Tooltip content={<Tip titulo={(l) => `Pneu com ${l} voltas`} valor={(v) => fmtVolta(v as number)} />} />
                            {compostosNaCurva.map((c) => (
                              <Line key={c} dataKey={c} name={nomeComposto(c)} stroke={corComposto(c)} strokeWidth={2}
                                    dot={false} activeDot={{ r: 5 }} connectNulls isAnimationActive={false} />
                            ))}
                          </LineChart>
                        </ResponsiveContainer>
                        <div className="legenda">
                          {compostosNaCurva.map((c) => <span key={c}><Pneu composto={c} />{nomeComposto(c)}</span>)}
                        </div>
                      </>
                    )}
                  </Carga>
                </Cartao>
              </div>
            </div>
          </>
        )}
      </Carga>
    </>
  );
}
