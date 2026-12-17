/**
 * Root component: the query client and the routes for the Ask, Search debug and Eval report
 * screens.
 *
 * @author Animesh Kumar Dubey
 */
import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { createBrowserRouter, createMemoryRouter, RouterProvider } from 'react-router';

import { Layout } from './components/Layout';
import { makeQueryClient } from './lib/queryClient';
import { AskPage } from './pages/AskPage';
import { EvalPage } from './pages/EvalPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SearchPage } from './pages/SearchPage';

const routes = [
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <AskPage /> },
      { path: 'search', element: <SearchPage /> },
      { path: 'eval', element: <EvalPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
];

/** initialPath switches to an in-memory router (tests); the app uses the browser's URL. */
export function App({ initialPath, client }: { initialPath?: string; client?: QueryClient }) {
  const [router] = useState(() =>
    initialPath
      ? createMemoryRouter(routes, { initialEntries: [initialPath] })
      : createBrowserRouter(routes),
  );
  const [queryClient] = useState(() => client ?? makeQueryClient());
  return (
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  );
}
