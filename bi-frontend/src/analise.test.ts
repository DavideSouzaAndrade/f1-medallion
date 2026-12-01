import { describe, expect, it } from "vitest";
import type { EventoStream, ParPrevistoReal, StatusPipeline, Volta, Replay } from "./api";
import { diferencas, estrategias, ordenarRanking, porMelhorVolta, semSaltos, torre } from "./analise";
import { corEquipe, tracoPiloto } from "./equipes";
import { fmtDif, fmtHa, fmtQuando, letraComposto, marcasTempo, nomeComposto } from "./format";
import { situacao } from "./situacao";

const volta = (d: number, n: number, extra: Partial<Volta> = {}): Volta => ({
  origem: "batch", session_key: 1, driver_number: d, lap_number: n, duracao_s: 90, composto: "MEDIUM",
  stint_number: 1, idade_pneu: n, eh_saida_box: false, eh_entrada_box: false, ...extra,
});
const evento = (d: number, n: number, real: number | null, previsto: number | null): EventoStream => ({
  evento_id: `${d}-${n}`, replay_id: "r", ts_evento: "", ts_processamento: "", session_key: 1, driver_number: d, piloto: `P${d}`,
  equipe: "Ferrari", lap_number: n, circuito: null, composto: "HARD", idade_pneu: 3, duracao_s: real, eh_saida_box: false,
  eh_entrada_box: false, apto_modelo: true, latencia_ms: 1, tempo_previsto_s: previsto, modelo_versao: null,
});

describe("estrategias", () => {
  it("abre um trecho por jogo de pneu, mesmo fora de ordem", () => {
    const r = estrategias([volta(1, 3, { stint_number: 2, composto: "HARD" }), volta(1, 1), volta(1, 2)]);
    expect(r[0].trechos).toEqual([{ composto: "MEDIUM", de: 1, ate: 2 }, { composto: "HARD", de: 3, ate: 3 }]);
  });
  it("jogo novo do mesmo composto é outro trecho", () => {
    expect(estrategias([volta(1, 1), volta(1, 2, { stint_number: 2 })])[0].trechos).toHaveLength(2);
  });
  it("sem stint_number, a troca de composto abre trecho", () => {
    const s = { stint_number: null };
    expect(estrategias([volta(1, 1, s), volta(1, 2, s), volta(1, 3, { ...s, composto: "SOFT" })])[0].trechos).toHaveLength(2);
  });
  it("quem andou mais vem primeiro", () => {
    expect(estrategias([volta(7, 1), volta(9, 1), volta(9, 2)]).map((l) => l.driver_number)).toEqual([9, 7]);
  });
});

describe("porMelhorVolta", () => {
  it("ignora box e volta sem tempo", () => {
    expect(porMelhorVolta([volta(1, 1, { duracao_s: 91 }), volta(2, 1, { duracao_s: 80, eh_saida_box: true }),
      volta(2, 2, { duracao_s: 92 }), volta(3, 1, { duracao_s: null })])).toEqual([1, 2]);
  });
});

describe("torre", () => {
  it("mostra a última volta de cada piloto, do pior para o melhor, e não esconde quem está sem previsão", () => {
    const t = torre([evento(1, 1, 99, 90), evento(1, 2, 90, 91), evento(2, 2, 92, 91), evento(3, 2, 95, null)]);
    expect(t.map((l) => [l.driver_number, l.diferenca_s])).toEqual([[2, 1], [1, -1], [3, null]]);
  });
});

describe("torre, abandono", () => {
  it("quem ficou três voltas para trás não lidera a lista para sempre", () => {
    const t = torre([evento(1, 5, 99, 90), evento(2, 8, 91, 90), evento(3, 6, 92, 90)]);
    expect(t.map((l) => [l.driver_number, l.atras])).toEqual([[3, false], [2, false], [1, true]]);
  });
});

describe("diferencas", () => {
  it("positivo é mais lento que o previsto", () => {
    const par = (d: number, real: number, prev: number) =>
      ({ driver_number: d, piloto: `P${d}`, duracao_s: real, tempo_previsto_s: prev }) as ParPrevistoReal;
    const r = diferencas([par(1, 89, 90), par(2, 92, 90), par(2, 90, 92)]);
    expect(r.map((l) => [l.driver_number, l.diferenca_media_s, l.mae_s, l.voltas])).toEqual([[2, 0, 2, 2], [1, -1, 1, 1]]);
  });
});

describe("gráficos", () => {
  it("volta que falta vira buraco", () => {
    expect(semSaltos([{ volta: 4, x: 1 }, { volta: 2, x: 2 }])).toEqual([{ volta: 2, x: 2 }, { volta: 3 }, { volta: 4, x: 1 }]);
    expect(semSaltos([])).toEqual([]);
  });
  it("poucas voltas não lideram o ranking", () => {
    const l = (driver_number: number, voltas: number, diferenca_media_s: number) =>
      ({ driver_number, piloto: "", equipe: null, voltas, diferenca_media_s, mae_s: 0 });
    expect(ordenarRanking([l(1, 1, 9), l(2, 40, -1), l(3, 40, 2)]).map((x) => x.driver_number)).toEqual([3, 2, 1]);
  });
  it("marcas em intervalos iguais", () => {
    expect(marcasTempo([83, 97])).toEqual([85, 90, 95]);
    expect(marcasTempo(undefined)).toBeUndefined();
  });
});

describe("equipes", () => {
  it("equipe desconhecida fica neutra", () => {
    expect(corEquipe("Ferrari")).toBe("var(--eq-ferrari)");
    expect(corEquipe("Equipe Nova")).toBe("var(--muted)");
    expect(corEquipe(null)).toBe("var(--muted)");
  });
  it("só o segundo piloto da equipe é tracejado", () => {
    const ps = [{ driver_number: 44, equipe: "Ferrari" }, { driver_number: 16, equipe: "Ferrari" }, { driver_number: 1, equipe: null }];
    expect(ps.map((p) => tracoPiloto(ps, p.driver_number))).toEqual(["5 4", undefined, undefined]);
  });
});

describe("textos", () => {
  it("diferença sempre com sinal", () => {
    expect([fmtDif(0.416), fmtDif(-1.2), fmtDif(0), fmtDif(null)]).toEqual(["+0,42 s", "−1,20 s", "0,00 s", "—"]);
  });
  it("evento de outro dia leva a data", () => {
    const agora = new Date(2026, 10, 30, 12);
    expect(fmtQuando(new Date(2026, 10, 6, 10, 22).toISOString(), agora)).toBe("06/11 10:22");
    expect(fmtQuando(new Date(2026, 10, 30, 10, 22, 30).toISOString(), agora)).toBe("10:22:30");
    expect(fmtHa(0, 24 * 86400_000)).toBe("há 24 dias");
  });
  it("pneu tem nome e letra", () => {
    expect([nomeComposto("HARD"), letraComposto("HARD"), nomeComposto(null), letraComposto("XYZ")]).toEqual(["Duro", "H", "Pneu não informado", "?"]);
  });
});

describe("situacao", () => {
  const st = (...falhas: string[]): StatusPipeline => ({ status: falhas.length ? "falha" : "ok", verificado_em: "",
    checagens: ["stream_recente", "latencia_p95", "dlq"].map((nome) => ({ nome, estado: falhas.includes(nome) ? "falha" : "ok", detalhe: "" })) });
  const semLatencia = { latencia_p95_ms: null };
  const emCurso = [{ em_curso: true }] as Replay[], encerradas = [{ em_curso: false }] as Replay[];

  it("sem corrida, parado não é falha", () => {
    const s = situacao(st("stream_recente", "latencia_p95"), encerradas, semLatencia);
    expect([s.tipo, s.checagens.map((c) => c.estado)]).toEqual(["espera", ["parado", "parado", "ok"]]);
  });
  it("falha de verdade continua falha", () => {
    expect(situacao(st("stream_recente", "dlq"), encerradas, semLatencia).tipo).toBe("falha");
    expect(situacao(st("stream_recente"), emCurso, semLatencia).tipo).toBe("falha");
    expect(situacao(st("stream_recente", "latencia_p95"), encerradas, { latencia_p95_ms: 99_000 }).tipo).toBe("falha");
  });
  it("sem saber das execuções, não afirma que está parado", () => {
    expect(situacao(st("stream_recente"), null, semLatencia).tipo).toBe("falha");
  });
  it("saudável", () => expect(situacao(st(), emCurso, { latencia_p95_ms: 900 }).tipo).toBe("ok"));
});
