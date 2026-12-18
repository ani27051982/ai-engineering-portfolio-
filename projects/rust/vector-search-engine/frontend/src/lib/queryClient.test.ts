// Tests for the query client's retry rule: client errors are final, other
// failures are retried twice.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it } from 'vitest';

import { ApiError } from '../api/client';
import { makeQueryClient } from './queryClient';

describe('makeQueryClient', () => {
  const retry = makeQueryClient().getDefaultOptions().queries?.retry as (
    count: number,
    err: unknown,
  ) => boolean;

  it('does not retry 4xx API errors', () => {
    expect(retry(0, new ApiError(401, 'no key'))).toBe(false);
    expect(retry(0, new ApiError(404, 'missing'))).toBe(false);
  });

  it('retries server and network errors twice', () => {
    expect(retry(0, new ApiError(503, 'down'))).toBe(true);
    expect(retry(1, new Error('network'))).toBe(true);
    expect(retry(2, new Error('network'))).toBe(false);
  });
});
