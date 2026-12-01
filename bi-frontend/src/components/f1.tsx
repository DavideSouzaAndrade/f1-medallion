// Peças visuais da F1: pneu, piloto com a cor da equipe, diferença para o previsto, ranking e estratégia.
import { corEquipe } from "../equipes";
import { blocoComposto, fmtDif, fmtInt, letraComposto, nomeComposto } from "../format";
import type { DiferencaPiloto } from "../api";
import { MIN_VOLTAS_RANKING, type Estrategia } from "../analise";

/** Pneu como na transmissão: anel colorido e a letra do composto (a cor nunca vem sozinha). */
export function Pneu({ composto, idade }: { composto: string | null; idade?: number | null }) {
  if (!composto) return <span className="apagado">—</span>;
  const texto = `${nomeComposto(composto)}${idade != null ? `, ${idade} volta${idade === 1 ? "" : "s"} de uso` : ""}`;
  return (
    <span className="pneu" title={texto}>
      <svg viewBox="0 0 24 24" width="20" height="20" role="img" aria-label={texto}>
        <circle cx="12" cy="12" r="11.5" fill="#17171a" />
        <circle cx="12" cy="12" r="9" fill="none" strokeWidth="2.6" style={{ stroke: `var(--anel-${composto.toLowerCase()}, #8b8b8b)` }} />
        <text x="12" y="16" textAnchor="middle" fontSize="11" fontWeight="700" fill="#fff">{letraComposto(composto)}</text>
      </svg>
      {idade != null && <span className="idade">{idade}</span>}
    </span>
  );
}

export function TagPiloto({ sigla, equipe, tracejado }: { sigla: string; equipe: string | null; tracejado?: boolean }) {
  const cor = corEquipe(equipe);
  return (
    <span className="tag-piloto" title={equipe ?? undefined}>
      <i style={tracejado ? { background: `repeating-linear-gradient(${cor} 0 4px, transparent 4px 6px)` } : { background: cor }} />
      <b>{sigla}</b>
    </span>
  );
}

/** Sinal e cor: + é mais lento que o previsto. O sinal basta para quem não distingue as cores. */
export function Diferenca({ s }: { s: number | null }) {
  if (s == null) return <span className="apagado">—</span>;
  return <span className={`dif ${s > 0 ? "lento" : "rapido"}`}>{fmtDif(s)}</span>;
}

/** Barras a partir do zero: para a direita, mais lento que o previsto; para a esquerda, mais rápido. */
export function Ranking({ linhas, escolhido, aoEscolher }: {
  linhas: DiferencaPiloto[]; escolhido?: string; aoEscolher: (piloto: string) => void;
}) {
  const max = Math.max(0.1, ...linhas.map((l) => Math.abs(l.diferenca_media_s)));
  return (
    <>
      <div className="ranking-eixo" aria-hidden><span>← mais rápido que o previsto</span><span>mais lento →</span></div>
      <ol className="ranking">
        {linhas.map((l) => (
          <li key={l.driver_number} className={l.voltas < MIN_VOLTAS_RANKING ? "pouco" : undefined}>
            <button aria-pressed={escolhido === l.piloto} onClick={() => aoEscolher(l.piloto)}
                    title={`${l.piloto}: ${fmtDif(l.diferenca_media_s)} por volta em ${fmtInt(l.voltas)} voltas; erro médio ${fmtDif(l.mae_s).replace("+", "")}`}>
              <TagPiloto sigla={l.piloto} equipe={l.equipe} />
              <span className="trilho">
                <i className={l.diferenca_media_s > 0 ? "lento" : "rapido"}
                   style={{ width: `${(50 * Math.abs(l.diferenca_media_s)) / max}%` }} />
              </span>
              <span className="valor">{fmtDif(l.diferenca_media_s)}</span>
              <span className="apagado n">{fmtInt(l.voltas)} v</span>
            </button>
          </li>
        ))}
      </ol>
    </>
  );
}

/** Uma linha por piloto, um bloco por jogo de pneu. */
export function GraficoEstrategia({ linhas, piloto }: {
  linhas: Estrategia[]; piloto: (n: number) => { sigla: string; equipe: string | null };
}) {
  const total = Math.max(1, ...linhas.map((l) => l.voltas));
  const marcas = [1, ...[0.25, 0.5, 0.75].map((f) => Math.round(total * f)), total].filter((m, i, a) => a.indexOf(m) === i);
  return (
    <div className="estrategia">
      {linhas.map((l) => (
        <div className="linha" key={l.driver_number}>
          <TagPiloto {...piloto(l.driver_number)} />
          <div className="faixa-voltas">
            {l.trechos.map((t) => {
              const n = t.ate - t.de + 1;
              return (
                <span key={t.de} className="trecho" title={`${nomeComposto(t.composto)} · voltas ${t.de} a ${t.ate} (${n})`}
                      style={{ left: `${(100 * (t.de - 1)) / total}%`, width: `calc(${(100 * n) / total}% - 2px)`,
                               background: blocoComposto(t.composto), color: `var(--tinta-${(t.composto ?? "x").toLowerCase()}, #fff)` }}>
                  {n / total > 0.07 ? letraComposto(t.composto) : ""}
                </span>
              );
            })}
          </div>
        </div>
      ))}
      <div className="linha eixo" aria-hidden>
        <span />
        <div className="faixa-voltas">
          {marcas.map((m) => <span key={m} style={{ left: `${(100 * (m - 0.5)) / total}%` }}>{m}</span>)}
        </div>
      </div>
    </div>
  );
}
