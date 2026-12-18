/**
 * Tests for the React Query client's retry rule: client errors are final, server and network
 * errors are retried twice.
 *
 * @author Animesh Kumar Dubey
 */
import { describe, expect, it } from 'vitest';

import { ApiError } from '../api/client';
import { makeQueryClient } from './queryClient';

type RetryRule = (count: number, err: unknown) => boolean;

describe('makeQueryClient', () => {
  const retry = makeQueryClient().getDefaultOptions().queries?.retry as RetryRule;

  it('does not retry client errors', () => {
    expect(retry(0, new ApiError(404, 'no such section'))).toBe(false);
    expect(retry(0, new ApiError(400, 'bad request'))).toBe(false);
  });

  it('retries server and network errors up to twice', () => {
    expect(retry(0, new ApiError(503, 'unavailable'))).toBe(true);
    expect(retry(1, new ApiError(0, 'network'))).toBe(true);
    expect(retry(2, new ApiError(500, 'boom'))).toBe(false);
    expect(retry(0, new Error('other'))).toBe(true);
  });

  it('keeps data fresh for five seconds and ignores window focus', () => {
    const queries = makeQueryClient().getDefaultOptions().queries;
    expect(queries?.staleTime).toBe(5_000);
    expect(queries?.refetchOnWindowFocus).toBe(false);
  });
});
