// Formatting helpers for numbers, durations, rates, scores, times, dates and
// answer citation markers.
//
// Author: Animesh Kumar Dubey

const intFmt = new Intl.NumberFormat('en-US');

export function formatInt(n: number): string {
  return intFmt.format(Math.round(n));
}

/** Milliseconds with a unit that keeps three significant digits: 0.4 ms, 13.3 ms, 1.77 s. */
export function formatMs(ms: number): string {
  if (!Number.isFinite(ms) || ms <= 0) return '0 ms';
  if (ms >= 1000) return `${(ms / 1000).toPrecision(3)} s`;
  if (ms >= 100) return `${ms.toFixed(0)} ms`;
  return `${ms.toPrecision(3).replace(/\.?0+$/, '')} ms`;
}

export function formatRate(perSecond: number): string {
  if (perSecond >= 100) return `${formatInt(perSecond)}/s`;
  return `${perSecond.toFixed(1)}/s`;
}

export function formatPercent(fraction: number): string {
  return `${(fraction * 100).toFixed(1)}%`;
}

export function formatScore(score: number): string {
  return score.toFixed(3);
}

/** Date and time in the viewer's locale; empty for a missing or zero Go time. */
export function formatTime(iso: string | undefined): string {
  if (!iso || iso.startsWith('0001-')) return '';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return '';
  return d.toLocaleString(undefined, {
    year: 'numeric',
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
  });
}

const OPS: Record<string, string> = { c: 'create', u: 'update', d: 'delete', r: 'snapshot' };

export function opLabel(op: string): string {
  return OPS[op] ?? op;
}

/** Converts a yyyy-mm-dd date input to RFC 3339 at UTC midnight, or undefined when empty. */
export function dateToRFC3339(value: string): string | undefined {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(value)) return undefined;
  return `${value}T00:00:00Z`;
}

/** Splits an answer into text and [n] citation markers. */
export function splitCitations(text: string): ({ text: string } | { n: number })[] {
  const out: ({ text: string } | { n: number })[] = [];
  const re = /\[(\d+)\]/g;
  let last = 0;
  for (const m of text.matchAll(re)) {
    if (m.index > last) out.push({ text: text.slice(last, m.index) });
    out.push({ n: Number(m[1]) });
    last = m.index + m[0].length;
  }
  if (last < text.length) out.push({ text: text.slice(last) });
  return out;
}
