// Display helpers for latencies, costs, rates, counts and UTC timestamps, plus
// the overall evaluator pass rate of a metrics group.
//
// Author: Animesh Kumar Dubey

import type { EvalTally } from '../api/types';

/** Milliseconds below one second, seconds with two decimals above. */
export function formatMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return '-';
  if (ms < 1000) return `${Math.round(ms)} ms`;
  return `${(ms / 1000).toFixed(2)} s`;
}

/** US dollars with enough digits for sub-cent LLM costs; null means "not priced". */
export function formatUsd(usd: number | null | undefined): string {
  if (usd === null || usd === undefined) return '-';
  if (usd === 0) return '$0';
  const digits = Math.abs(usd) < 0.01 ? 6 : 4;
  return `$${usd.toFixed(digits)}`;
}

/** A 0..1 rate as a percentage with one decimal. */
export function formatRate(rate: number | null | undefined): string {
  if (rate === null || rate === undefined) return '-';
  return `${(rate * 100).toFixed(1)}%`;
}

export function formatCount(n: number | null | undefined): string {
  if (n === null || n === undefined) return '-';
  return n.toLocaleString('en-US');
}

/**
 * Timestamps are shown in UTC on purpose: the demo day is a fixed UTC day and the alert
 * transitions in the README are quoted in UTC, so the console must match them whatever the
 * browser's time zone is.
 */
export function formatTime(iso: string | null | undefined): string {
  if (!iso) return '-';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return iso;
  return `${d.toISOString().slice(0, 19).replace('T', ' ')} UTC`;
}

/** Pass rate over every evaluator of a group (passed / total), null when nothing was evaluated. */
export function overallPassRate(evals: Record<string, EvalTally>): number | null {
  let total = 0;
  let passed = 0;
  for (const tally of Object.values(evals)) {
    total += tally.total;
    passed += tally.passed;
  }
  return total === 0 ? null : passed / total;
}

/** Tone of a rate badge: green at or above 95%, amber from 80%, red below. */
export function rateTone(rate: number | null): 'neutral' | 'green' | 'amber' | 'red' {
  if (rate === null) return 'neutral';
  if (rate >= 0.95) return 'green';
  if (rate >= 0.8) return 'amber';
  return 'red';
}
