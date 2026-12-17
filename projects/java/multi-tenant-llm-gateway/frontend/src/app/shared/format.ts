// Formatting helpers for integers, dollars, percentages and times, plus stand-
// in provider detection.
//
// Author: Animesh Kumar Dubey

const integer = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });

/** 12345 -> "12,345" */
export function formatInt(value: number | null | undefined): string {
  return value == null ? '–' : integer.format(value);
}

/** US dollars with enough decimals for per-request LLM costs: up to six below a cent, otherwise two. */
export function formatUsd(value: number | null | undefined): string {
  if (value == null) {
    return '–';
  }
  const digits = value !== 0 && Math.abs(value) < 0.01 ? 6 : 2;
  return (
    '$' + value.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: digits })
  );
}

/** 0.4567 -> "45.7 %"; null when the denominator is zero. */
export function formatPercent(part: number, whole: number): string | null {
  if (!whole) {
    return null;
  }
  return ((part / whole) * 100).toFixed(1) + ' %';
}

/** ISO-8601 instant -> local date and time, e.g. "16 Dec 2026, 10:05:31". */
export function formatTime(iso: string | null | undefined): string {
  if (!iso) {
    return '–';
  }
  const date = new Date(iso);
  return Number.isNaN(date.getTime())
    ? iso
    : date.toLocaleString('en-GB', {
        day: '2-digit',
        month: 'short',
        year: 'numeric',
        hour: '2-digit',
        minute: '2-digit',
        second: '2-digit',
      });
}

/** Stand-in providers that answer without a real model (offline default and fallback demo). */
const STAND_INS = new Set(['echo', 'failing']);

export function isStandIn(provider: string | null | undefined): boolean {
  return provider != null && STAND_INS.has(provider);
}
