// Builds the React Query client with a short stale time and no retries on
// client errors.
//
// Author: Animesh Kumar Dubey

import { MutationCache, QueryCache, QueryClient } from '@tanstack/react-query';

import { ApiError } from '../api/client';
import { ME } from './session';

export function makeQueryClient(): QueryClient {
  /** Any request can be the one that finds out that the sign-in has ended. */
  const onError = (error: Error) => {
    if (error instanceof ApiError && error.status === 401) client.setQueryData(ME, 'ended');
  };
  const client: QueryClient = new QueryClient({
    queryCache: new QueryCache({ onError }),
    mutationCache: new MutationCache({ onError }),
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
  return client;
}
