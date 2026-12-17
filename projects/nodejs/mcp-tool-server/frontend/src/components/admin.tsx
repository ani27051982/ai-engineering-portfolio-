// Admin UI pieces: outcome and scope badges, a rate limit bucket gauge and
// admin key error states.
//
// Author: Animesh Kumar Dubey

import type { ReactNode } from 'react';
import { Link } from 'react-router';
import { ApiError } from '../api/http';
import type { Bucket, Outcome } from '../api/types';
import { formatNumber } from '../lib/format';
import { Badge, ErrorState, type Tone } from './ui';

const OUTCOME_TONES: Partial<Record<string, Tone>> & Record<Outcome, Tone> = {
  ok: 'green',
  denied: 'red',
  rate_limited: 'amber',
  invalid: 'violet',
  error: 'red',
};

export function OutcomeBadge({ outcome }: { outcome: string }) {
  const tone = OUTCOME_TONES[outcome] ?? 'neutral';
  return <Badge tone={tone}>{outcome.replace('_', ' ')}</Badge>;
}

export function ScopeBadge({ scope }: { scope: string }) {
  const write = scope.endsWith(':write');
  return (
    <Badge tone={write ? 'amber' : 'blue'} title={write ? 'Write scope' : 'Read scope'}>
      {scope}
    </Badge>
  );
}

/** Tokens left in a bucket as a bar, with the numbers beside it. */
export function BucketGauge({ bucket }: { bucket: Bucket }) {
  const ratio = bucket.capacity > 0 ? Math.min(bucket.tokens / bucket.capacity, 1) : 0;
  const color = ratio < 0.2 ? 'bg-red-500' : ratio < 0.5 ? 'bg-amber-500' : 'bg-emerald-500';
  const label = bucket.scope === 'tool' ? `tool ${bucket.tool ?? ''}` : 'client';
  return (
    <div className="min-w-56">
      <div className="flex items-baseline justify-between gap-3 text-xs">
        <span className="font-medium text-slate-700">{label}</span>
        <span className="text-slate-500 tabular-nums">
          {formatNumber(bucket.tokens, 2)} of {bucket.capacity} tokens, +
          {formatNumber(bucket.refill_per_sec, 2)}/s
        </span>
      </div>
      <div
        role="meter"
        aria-label={`${label} bucket`}
        aria-valuemin={0}
        aria-valuemax={bucket.capacity}
        aria-valuenow={bucket.tokens}
        className="mt-1 h-2 overflow-hidden rounded-full bg-slate-100"
      >
        <div className={`h-full ${color}`} style={{ width: `${String(ratio * 100)}%` }} />
      </div>
    </div>
  );
}

/** Shown instead of an admin page while no admin key is stored in this tab. */
export function AdminKeyMissing() {
  return (
    <div className="rounded-xl border border-amber-200 bg-amber-50 px-4 py-3 text-sm text-amber-900">
      <p className="font-medium">An admin key is needed for this page</p>
      <p className="mt-1">
        The /admin API only answers requests with the admin key (the one whose SHA-256 digest is in
        ADMIN_KEY_SHA256). Enter it on the{' '}
        <Link className="font-medium underline" to="/keys">
          Keys
        </Link>{' '}
        page; it stays in this browser tab only.
      </p>
    </div>
  );
}

/** Admin-specific wording for 401 and 404, the generic error state otherwise. */
export function AdminError({ error, onRetry }: { error: unknown; onRetry?: () => void }) {
  if (error instanceof ApiError && (error.status === 401 || error.status === 404)) {
    const title =
      error.status === 401 ? 'The admin key was rejected' : 'The admin API is switched off';
    const body: ReactNode =
      error.status === 401 ? (
        <>
          The server did not accept the stored admin key. Check it on the{' '}
          <Link className="font-medium underline" to="/keys">
            Keys
          </Link>{' '}
          page. Client API keys cannot read /admin.
        </>
      ) : (
        'The server answers 404 for /admin, which means ADMIN_KEY_SHA256 is not set. Set it to the digest of an admin key (npm run hash-key) and restart the server.'
      );
    return (
      <div
        role="alert"
        className="rounded-xl border border-red-200 bg-red-50 px-4 py-3 text-sm text-red-800"
      >
        <p className="font-medium">{title}</p>
        <p className="mt-1">{body}</p>
      </div>
    );
  }
  return <ErrorState error={error} onRetry={onRetry} />;
}
