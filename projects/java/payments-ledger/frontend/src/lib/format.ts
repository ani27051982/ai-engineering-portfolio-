// Formatting helpers: money in minor units, dates, and the colour of each payment state and
// reconciliation outcome.
//
// Author: Animesh Kumar Dubey

import type { Outcome, PaymentState } from '../api/types';
import type { Tone } from '../components/ui';

/** All four supported currencies have two decimal places. */
const MINOR_DIGITS = 2;

/** 123456 minor units of EUR -> "€1,234.56". Integer arithmetic until the very end. */
export function money(minor: number, currency: string): string {
  try {
    return new Intl.NumberFormat('en-GB', {
      style: 'currency',
      currency,
      minimumFractionDigits: MINOR_DIGITS,
    }).format(minor / 10 ** MINOR_DIGITS);
  } catch {
    return `${(minor / 10 ** MINOR_DIGITS).toFixed(MINOR_DIGITS)} ${currency}`;
  }
}

/** "12.34" -> 1234 minor units; null when the text is not a positive amount with at most 2 decimals. */
export function parseMajor(text: string): number | null {
  const m = /^\s*(\d{1,9})(?:\.(\d{1,2}))?\s*$/.exec(text);
  if (!m) return null;
  const whole = Number(m[1]);
  const frac = Number((m[2] ?? '').padEnd(2, '0'));
  const minor = whole * 100 + frac;
  return minor > 0 ? minor : null;
}

export function dateTime(iso: string): string {
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return d.toISOString().replace('T', ' ').slice(0, 19) + ' UTC';
}

export function shortId(id: string): string {
  return id.length > 16 ? `${id.slice(0, 12)}…` : id;
}

export const STATE_TONE: Record<PaymentState, Tone> = {
  CREATED: 'neutral',
  AUTHORIZED: 'blue',
  CAPTURED: 'violet',
  SETTLED: 'green',
  VOIDED: 'neutral',
  FAILED: 'red',
  PARTIALLY_REFUNDED: 'amber',
  REFUNDED: 'amber',
};

export const OUTCOME_TONE: Record<Outcome, Tone> = {
  matched: 'green',
  amount_mismatch: 'red',
  currency_mismatch: 'red',
  missing_in_ledger: 'amber',
  missing_in_file: 'amber',
  duplicate_in_file: 'violet',
  already_settled: 'neutral',
};

export function label(snake: string): string {
  return snake.replaceAll('_', ' ').toLowerCase();
}
