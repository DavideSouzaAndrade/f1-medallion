// Cor de equipe e traço do piloto. As cores em si ficam no theme.css (claro e escuro têm passos próprios).
import type { Piloto } from "./api";

const VARIAVEL: Record<string, string> = {
  "mclaren": "mclaren", "ferrari": "ferrari", "mercedes": "mercedes", "red bull racing": "redbull",
  "aston martin": "aston", "alpine": "alpine", "williams": "williams", "haas f1 team": "haas",
  "racing bulls": "rb", "rb": "rb", "alphatauri": "rb",
  "kick sauber": "sauber", "alfa romeo": "sauber", "audi": "audi", "cadillac": "cadillac",
};

/** Equipe que não está na lista fica cinza: melhor sem cor do que com a cor de outra. */
export function corEquipe(equipe: string | null | undefined): string {
  const v = VARIAVEL[(equipe ?? "").trim().toLowerCase()];
  return v ? `var(--eq-${v})` : "var(--muted)";
}

/** Companheiros têm a mesma cor: o segundo da equipe ganha traço, para os dois não se confundirem. */
export function tracoPiloto(pilotos: Pick<Piloto, "driver_number" | "equipe">[], numero: number): string | undefined {
  const eu = pilotos.find((p) => p.driver_number === numero);
  if (!eu?.equipe) return undefined;
  const daEquipe = pilotos.filter((p) => p.equipe === eu.equipe).map((p) => p.driver_number).sort((a, b) => a - b);
  return daEquipe.indexOf(numero) % 2 === 1 ? "5 4" : undefined;
}
