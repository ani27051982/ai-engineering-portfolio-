// Author: Animesh Kumar Dubey

/** Formats a microsecond count as milliseconds with sensible precision. */
export function formatMicros(us: number | undefined): string {
  if (us === undefined) return '-';
  const ms = us / 1000;
  return ms < 10 ? `${ms.toFixed(2)} ms` : `${ms.toFixed(0)} ms`;
}

export function formatDate(iso: string | undefined): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

/** True when a component name reported by the API is an offline stand-in, not a model. */
export function isStandIn(name: string | undefined): boolean {
  return !!name && /stand-?in|hashing/i.test(name);
}

/** Total of a timings map, in microseconds. */
export function totalMicros(t: Record<string, number> | null | undefined): number | undefined {
  if (!t) return undefined;
  if (typeof t.total === 'number') return t.total;
  const values = Object.values(t);
  return values.length ? values.reduce((a, b) => a + b, 0) : undefined;
}

/** Document ids accepted by the API (domain.ValidDocID). */
export const ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$/;

/** Derives a valid document id from a file name ("Q3 plan.md" -> "q3-plan"). */
export function idFromFileName(name: string): string {
  return name
    .replace(/\.[^.]+$/, '')
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, '-')
    .replace(/^[^a-z0-9]+|-+$/g, '')
    .slice(0, 128);
}
