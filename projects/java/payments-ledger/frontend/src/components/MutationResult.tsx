// One line under a form that says what the last call did: created, replayed from the
// idempotency store, or failed (with the problem code and whether a retry reuses the key).
//
// Author: Animesh Kumar Dubey

import type { Mutation } from '../api/types';
import { isRetryable } from '../lib/useIdempotentAction';
import { ErrorPanel } from './ui';

export function MutationResult({
  data,
  error,
  what,
}: {
  data: Mutation<unknown> | undefined;
  error: unknown;
  what: string;
}) {
  if (error) {
    return (
      <div className="mt-3 space-y-1">
        <ErrorPanel error={error} title={`${what} failed`} />
        {isRetryable(error) && (
          <p className="text-xs text-slate-600">
            The outcome is unknown, so trying again sends the same Idempotency-Key and cannot apply
            it twice.
          </p>
        )}
      </div>
    );
  }
  if (!data) return null;
  return (
    <p role="status" className="mt-3 text-sm text-slate-700">
      {what}: HTTP {data.status}
      {data.replayed ? ', replayed from the idempotency store' : ''} (key{' '}
      <code className="font-mono text-xs">{data.idempotencyKey}</code>)
    </p>
  );
}
