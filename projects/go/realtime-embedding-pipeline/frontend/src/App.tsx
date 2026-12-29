// Root React component that sets up the query client and routes for the
// pipeline console pages.
//
// Author: Animesh Kumar Dubey

import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { useEffect, useState } from 'react';
import {
  createBrowserRouter,
  createMemoryRouter,
  RouterProvider,
  type RouteObject,
} from 'react-router';

import { Layout } from './components/Layout';
import { getApiKey, subscribeApiKey } from './lib/apiKey';
import { makeQueryClient } from './lib/queryClient';
import { DashboardPage } from './pages/DashboardPage';
import { DLQPage } from './pages/DLQPage';
import { EntitiesPage } from './pages/EntitiesPage';
import { EntityPage } from './pages/EntityPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SearchPage } from './pages/SearchPage';
import { SettingsPage } from './pages/SettingsPage';
import { SuggestPage } from './pages/SuggestPage';

const routes: RouteObject[] = [
  {
    element: <Layout />,
    children: [
      { index: true, element: <DashboardPage /> },
      { path: 'search', element: <SearchPage /> },
      { path: 'entities', element: <EntitiesPage /> },
      { path: 'entities/:id', element: <EntityPage /> },
      { path: 'suggest', element: <SuggestPage /> },
      { path: 'dlq', element: <DLQPage /> },
      { path: 'settings', element: <SettingsPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
];

/** The app; tests pass a memory router path and their own query client. */
export function App({ initialPath, client }: { initialPath?: string; client?: QueryClient }) {
  const [queryClient] = useState(() => client ?? makeQueryClient());
  const [router] = useState(() =>
    initialPath
      ? createMemoryRouter(routes, { initialEntries: [initialPath] })
      : createBrowserRouter(routes),
  );
  // The key selects the tenant: what was loaded with one key must not be shown with the next.
  useEffect(() => {
    let last = getApiKey();
    return subscribeApiKey(() => {
      if (getApiKey() === last) return;
      last = getApiKey();
      void queryClient.resetQueries();
    });
  }, [queryClient]);
  return (
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  );
}
