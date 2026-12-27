// A React Query mutation that owns the Idempotency-Key of one user action.
//
// The key is created on the first attempt and kept while the same arguments are retried after a
// network failure, a 5xx or a 409 request_in_progress, so the server replays the stored result
// instead of charging, capturing or refunding twice. A success, a definite error or different
// arguments start a new key.
//
// Author: Animesh Kumar Dubey

import { useMutation, useQueryClient } from '@tanstack/react-query';
import { useRef } from 'react';

import { ApiError, newIdempotencyKey } from '../api/client';
import type { Mutation } from '../api/types';

/**
 * Errors after which the outcome is unknown, so a retry must reuse the key. Every 5xx is one: the
 * connection to the database can break after the commit, and the service then answers 500 or 503.
 */
export function isRetryable(error: unknown): boolean {
  return (
    error instanceof ApiError &&
    (error.offline || error.status >= 500 || error.code === 'request_in_progress')
  );
}

/** Every action moves money, so all of these show old numbers after it. */
const CHANGED_BY_EVERY_ACTION = [
  ['payments'],
  ['payment'],
  ['stats'],
  ['trial-balance'],
  ['balances'],
  ['postings'],
];

export function useIdempotentAction<A, T>(
  run: (args: A, key: string) => Promise<Mutation<T>>,
  { prefix, invalidate = [] }: { prefix: string; invalidate?: string[][] },
) {
  const client = useQueryClient();
  const pending = useRef<{ key: string; args: string } | null>(null);
  return useMutation({
    mutationFn: (args: A) => {
      const fingerprint = JSON.stringify(args);
      if (pending.current?.args !== fingerprint) {
        pending.current = { key: newIdempotencyKey(prefix), args: fingerprint };
      }
      return run(args, pending.current.key);
    },
    onSuccess: async () => {
      pending.current = null;
      await Promise.all(
        [...CHANGED_BY_EVERY_ACTION, ...invalidate].map((queryKey) =>
          client.invalidateQueries({ queryKey }),
        ),
      );
    },
    onError: (error) => {
      if (!isRetryable(error)) pending.current = null;
    },
  });
}
