// Formatting helpers for counts, money, model scores, latencies, percentages
// and timestamps.
//
// Author: Animesh Kumar Dubey

const integer = new Intl.NumberFormat('en-US', { maximumFractionDigits: 0 });

/** 12345 -> "12,345" */
export function formatInt(value: number | null | undefined): string {
  return value == null ? '–' : integer.format(value);
}

/** 129.9, "EUR" -> "EUR 129.90". The ISO code is shown as is; this service does no FX conversion. */
export function formatMoney(
  amount: number | null | undefined,
  currency: string | null | undefined,
): string {
  if (amount == null) {
    return '–';
  }
  const value = amount.toLocaleString('en-US', {
    minimumFractionDigits: 2,
    maximumFractionDigits: 2,
  });
  return currency ? `${currency} ${value}` : value;
}

/** Model score with three decimals; a missing score (fallback, hard rule) shows as "no score". */
export function formatScore(score: number | null | undefined): string {
  return score == null ? 'no score' : score.toFixed(3);
}

/** Milliseconds with up to two decimals: 13.204 -> "13.2 ms", 0.5 -> "0.5 ms". */
export function formatMs(value: number | null | undefined): string {
  if (value == null) {
    return '–';
  }
  return (value >= 100 ? value.toFixed(0) : value.toFixed(value >= 10 ? 1 : 2)) + ' ms';
}

/** 0.25 -> "25.0 %"; null when the denominator is zero. */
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
