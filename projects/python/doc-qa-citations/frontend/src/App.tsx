// Root React component that sets up the query client and routes for the ask,
// documents, search and system pages.
//
// Author: Animesh Kumar Dubey

import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { createBrowserRouter, createMemoryRouter, RouterProvider } from 'react-router';

import { Layout } from './components/Layout';
import { makeQueryClient } from './lib/queryClient';
import { AskPage } from './pages/AskPage';
import { DocumentsPage } from './pages/DocumentsPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SearchPage } from './pages/SearchPage';
import { SystemPage } from './pages/SystemPage';

const routes = [
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <AskPage /> },
      { path: 'documents', element: <DocumentsPage /> },
      { path: 'search', element: <SearchPage /> },
      { path: 'system', element: <SystemPage /> },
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
