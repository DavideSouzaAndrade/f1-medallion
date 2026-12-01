// Contas das telas, sem React: dá para testar sem navegador.
import type { DiferencaPiloto, EventoStream, ParPrevistoReal, Volta } from "./api";

export interface Trecho { composto: string | null; de: number; ate: number }
export interface Estrategia { driver_number: number; trechos: Trecho[]; voltas: number }

/** Uma linha por piloto, um trecho por jogo de pneu. Sem stint_number, troca de composto abre trecho novo.
 *  Ordem: quem completou mais voltas primeiro (não é a classificação, que esta API não tem). */
export function estrategias(voltas: Volta[]): Estrategia[] {
  const porPiloto = new Map<number, Volta[]>();
  for (const v of voltas) porPiloto.set(v.driver_number, [...(porPiloto.get(v.driver_number) ?? []), v]);
  const saida = [...porPiloto.entries()].map(([driver_number, vs]) => {
    const trechos: Trecho[] = [];
    let anterior: Volta | null = null;
    for (const v of [...vs].sort((a, b) => a.lap_number - b.lap_number)) {
      const mudou = !anterior || (v.stint_number != null && anterior.stint_number != null
        ? v.stint_number !== anterior.stint_number
        : v.composto !== anterior.composto);
      if (mudou) trechos.push({ composto: v.composto, de: v.lap_number, ate: v.lap_number });
      else trechos[trechos.length - 1].ate = v.lap_number;
      anterior = v;
    }
    return { driver_number, trechos, voltas: Math.max(...vs.map((v) => v.lap_number)) };
  });
  return saida.sort((a, b) => b.voltas - a.voltas || a.driver_number - b.driver_number);
}

/** Uma entrada por volta, da primeira à última: volta que falta vira buraco na linha, em vez de o gráfico
 *  ligar a 2 à 7 como se fossem vizinhas. */
export function semSaltos<T extends { volta: number }>(linhas: T[]): (T | { volta: number })[] {
  if (!linhas.length) return [];
  const por = new Map(linhas.map((l) => [l.volta, l]));
  const de = Math.min(...por.keys()), ate = Math.max(...por.keys());
  return Array.from({ length: ate - de + 1 }, (_, i) => por.get(de + i) ?? { volta: de + i });
}

/** Média de uma ou duas voltas não é comparável com a da prova inteira: vai para o fim da lista. */
export const MIN_VOLTAS_RANKING = 5;
export const ordenarRanking = (ls: DiferencaPiloto[]): DiferencaPiloto[] =>
  [...ls].sort((a, b) => Number(a.voltas < MIN_VOLTAS_RANKING) - Number(b.voltas < MIN_VOLTAS_RANKING)
    || b.diferenca_media_s - a.diferenca_media_s);

export const limpa = (v: { duracao_s: number | null; eh_entrada_box: boolean | null; eh_saida_box: boolean | null }) =>
  v.duracao_s != null && !v.eh_entrada_box && !v.eh_saida_box;

/** Pilotos da melhor volta mais rápida para a mais lenta. */
export function porMelhorVolta(voltas: Volta[]): number[] {
  const melhor = new Map<number, number>();
  for (const v of voltas) if (limpa(v)) melhor.set(v.driver_number, Math.min(melhor.get(v.driver_number) ?? Infinity, v.duracao_s!));
  return [...melhor.entries()].sort((a, b) => a[1] - b[1]).map(([n]) => n);
}

export interface LinhaTorre {
  driver_number: number; piloto: string; equipe: string | null; lap_number: number;
  composto: string | null; idade_pneu: number | null;
  duracao_s: number | null; tempo_previsto_s: number | null;
  /** real − previsto: positivo = mais lento que o previsto. null quando a volta não recebe previsão. */
  diferenca_s: number | null;
  /** Três ou mais voltas atrás do líder: abandonou, ou a "última volta" dele já não diz nada sobre agora. */
  atras: boolean;
}

/** A última volta de cada piloto, do mais acima do previsto para o mais abaixo. Quem está sem previsão
 *  (box, volta incompleta) fica no fim, em vez de sumir da tela. */
export function torre(eventos: EventoStream[]): LinhaTorre[] {
  const ultima = new Map<number, EventoStream>();
  for (const e of eventos) {
    const atual = ultima.get(e.driver_number);
    if (!atual || e.lap_number >= atual.lap_number) ultima.set(e.driver_number, e);
  }
  const lider = Math.max(0, ...[...ultima.values()].map((e) => e.lap_number));
  return [...ultima.values()].map((e) => ({
    atras: lider - e.lap_number >= 3,
    driver_number: e.driver_number, piloto: e.piloto, equipe: e.equipe ?? null, lap_number: e.lap_number,
    composto: e.composto, idade_pneu: e.idade_pneu ?? null, duracao_s: e.duracao_s, tempo_previsto_s: e.tempo_previsto_s,
    diferenca_s: e.duracao_s != null && e.tempo_previsto_s != null ? e.duracao_s - e.tempo_previsto_s : null,
  })).sort((a, b) => Number(a.atras) - Number(b.atras) || (b.diferenca_s ?? -Infinity) - (a.diferenca_s ?? -Infinity) || a.driver_number - b.driver_number);
}

/** Plano B do ranking, se a API no ar for anterior ao campo por_piloto: só com as voltas que ela mandou. */
export function diferencas(pares: ParPrevistoReal[]): DiferencaPiloto[] {
  const grupos = new Map<number, ParPrevistoReal[]>();
  for (const p of pares) grupos.set(p.driver_number, [...(grupos.get(p.driver_number) ?? []), p]);
  return [...grupos.values()].map((ps) => ({
    driver_number: ps[0].driver_number, piloto: ps[0].piloto, equipe: null, voltas: ps.length,
    diferenca_media_s: ps.reduce((s, p) => s + p.duracao_s - p.tempo_previsto_s, 0) / ps.length,
    mae_s: ps.reduce((s, p) => s + Math.abs(p.duracao_s - p.tempo_previsto_s), 0) / ps.length,
  })).sort((a, b) => b.diferenca_media_s - a.diferenca_media_s);
}
