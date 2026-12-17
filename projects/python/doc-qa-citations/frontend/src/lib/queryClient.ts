// Builds the React Query client with a short stale time and no retries on
// client errors.
//
// Author: Animesh Kumar Dubey

import { QueryClient } from '@tanstack/react-query';

import { ApiError } from '../api/client';

export function makeQueryClient(): QueryClient {
  return new QueryClient({
    defaultOptions: {
      queries: {
        staleTime: 5_000,
        refetchOnWindowFocus: false,
        // Client errors (not found, bad request) will not change on a retry.
        retry: (count, err) =>
          !(err instanceof ApiError && err.status >= 400 && err.status < 500) && count < 2,
      },
    },
  });
}
