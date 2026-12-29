// Formatting helpers for dates, counts, dollars, percentages, latencies,
// outcomes and reason codes.
//
// Author: Animesh Kumar Dubey

import type { Outcome, OutcomeCounts } from '../api/types';

/** An ISO moment as the value of a datetime-local input (local time, minutes). */
export function toLocalInput(iso: string): string {
  const d = new Date(iso);
  return new Date(d.getTime() - d.getTimezoneOffset() * 60_000).toISOString().slice(0, 16);
}

export function formatDate(iso: string | undefined | null): string {
  if (!iso) return '-';
  const d = new Date(iso);
  return Number.isNaN(d.getTime()) ? iso : d.toLocaleString();
}

/** Counts in full under 10,000, compact above: 950, 12.9K, 4.2M. */
export function formatCount(n: number): string {
  if (Math.abs(n) < 10_000) return n.toLocaleString('en-US');
  if (Math.abs(n) < 1_000_000) return `${(n / 1000).toFixed(1).replace(/\.0$/, '')}K`;
  return `${(n / 1_000_000).toFixed(1).replace(/\.0$/, '')}M`;
}

/** US dollars; small amounts keep enough digits to stay non-zero. */
export function formatUsd(v: number): string {
  if (v === 0) return '$0';
  if (Math.abs(v) >= 1) return `$${v.toFixed(2)}`;
  if (Math.abs(v) >= 0.01) return `$${v.toFixed(4)}`;
  return `$${v.toPrecision(2)}`;
}

export function formatPercent(ratio: number, digits = 1): string {
  if (!Number.isFinite(ratio)) return '-';
  if (ratio > 0 && ratio < 0.001) return '<0.1%';
  return `${(ratio * 100).toFixed(digits)}%`;
}

export function formatMs(ms: number | null | undefined): string {
  if (ms === null || ms === undefined) return '-';
  return ms < 1000 ? `${ms} ms` : `${(ms / 1000).toFixed(2)} s`;
}

export function totalOf(c: OutcomeCounts): number {
  return c.allowed + c.redacted + c.blocked + c.error;
}

/** True when an upstream reported by the API is the offline stand-in, not a model. */
export function isStandIn(kindOrId: string | null | undefined): boolean {
  return !!kindOrId && /stand-?in/i.test(kindOrId);
}

export const outcomeLabel: Record<Outcome, string> = {
  allowed: 'Allowed',
  redacted: 'Redacted',
  blocked: 'Blocked',
  error: 'Error',
};

/** Human labels for the reason codes in src/proxy.rs and src/guard.rs. */
const reasonLabels: Record<string, string> = {
  prompt_injection: 'Prompt injection',
  pii_blocked: 'Personal data or secret in prompt',
  denied_topic: 'Denied topic',
  input_too_long: 'Input too long',
  output_blocked: 'Reply withheld by output scan',
  schema_validation_failed: 'Reply failed JSON schema',
  rate_limited: 'Rate limited',
  budget_exceeded: 'Token budget exceeded',
  upstream_unavailable: 'Upstream unavailable',
  upstream_client_error: 'Upstream rejected request',
  upstream_stream_error: 'Upstream stream failed',
  client_disconnected: 'Client disconnected',
  model_not_allowed: 'Model not allowed',
  stream_not_supported: 'Stream not supported',
  invalid_request: 'Invalid request',
  invalid_json: 'Invalid JSON',
};

export function reasonLabel(code: string): string {
  return reasonLabels[code] ?? code.replace(/_/g, ' ');
}

/** Short tick labels for a time axis, by bucket width. */
export function formatTick(iso: string, bucketSecs: number): string {
  const d = new Date(iso);
  if (bucketSecs >= 86_400)
    return d.toLocaleDateString(undefined, { month: 'short', day: 'numeric' });
  if (bucketSecs >= 3600 * 3)
    return d.toLocaleString(undefined, { month: 'short', day: 'numeric', hour: '2-digit' });
  return d.toLocaleTimeString(undefined, { hour: '2-digit', minute: '2-digit' });
}
