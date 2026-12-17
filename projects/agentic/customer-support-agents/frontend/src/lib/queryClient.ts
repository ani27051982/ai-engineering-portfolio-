// Creates the React Query client, with no retries for 4xx API errors and short
// stale times.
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
        // Retrying a refused key or a missing record only delays the message.
        retry: (count, err) =>
          !(err instanceof ApiError && err.status >= 400 && err.status < 500) && count < 2,
      },
    },
  });
}
