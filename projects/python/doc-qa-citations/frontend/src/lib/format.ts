// Author: Animesh Kumar Dubey

/** A piece of an answer: plain text, or a citation marker such as [2]. */
export type AnswerPart = { kind: 'text'; text: string } | { kind: 'cite'; n: number };

/** Splits "... holidays [1]. Also [2][3]." into text and citation markers. Only numbers that
 * are real citations become markers, so a literal "[7]" in the text stays text. */
export function splitAnswer(answer: string, known: Iterable<number>): AnswerPart[] {
  const valid = new Set(known);
  const parts: AnswerPart[] = [];
  let last = 0;
  for (const match of answer.matchAll(/\[(\d{1,3})\]/g)) {
    const n = Number(match[1]);
    if (!valid.has(n)) continue;
    if (match.index > last) parts.push({ kind: 'text', text: answer.slice(last, match.index) });
    parts.push({ kind: 'cite', n });
    last = match.index + match[0].length;
  }
  if (last < answer.length) parts.push({ kind: 'text', text: answer.slice(last) });
  return parts;
}

/** The offline stand-ins name themselves "...stand-in..."; the UI labels them as such. */
export function isStandIn(name: string | null | undefined): boolean {
  return Boolean(name?.includes('stand-in'));
}

export function percent(value: number, digits = 0): string {
  return `${(value * 100).toFixed(digits)}%`;
}

export function formatDate(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  return date.toISOString().slice(0, 16).replace('T', ' ') + ' UTC';
}

export function shortHash(hash: string): string {
  return hash.slice(0, 12);
}

const UPLOAD_TYPES = ['.pdf', '.md', '.txt'];

export function acceptedFile(name: string): boolean {
  const lower = name.toLowerCase();
  return UPLOAD_TYPES.some((ext) => lower.endsWith(ext));
}

export const ACCEPT = UPLOAD_TYPES.join(',');
