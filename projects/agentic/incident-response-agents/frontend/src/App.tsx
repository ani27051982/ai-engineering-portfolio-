// Root React component that sets up the query client and routes for the
// incident, approval and settings pages.
//
// Author: Animesh Kumar Dubey

import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import {
  createBrowserRouter,
  createMemoryRouter,
  RouterProvider,
  type RouteObject,
} from 'react-router';

import { Layout } from './components/Layout';
import { makeQueryClient } from './lib/queryClient';
import { ApprovalsPage } from './pages/ApprovalsPage';
import { IncidentPage } from './pages/IncidentPage';
import { IncidentsPage } from './pages/IncidentsPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { SettingsPage } from './pages/SettingsPage';
import { TriggerPage } from './pages/TriggerPage';

// UI paths avoid the API's own (/alerts, /incidents, /scenarios), which the cloud ingresses
// route straight to the API; an incident is /incident/{id}, singular.
const routes: RouteObject[] = [
  {
    element: <Layout />,
    children: [
      { index: true, element: <IncidentsPage /> },
      { path: 'incident/:id', element: <IncidentPage /> },
      { path: 'approvals', element: <ApprovalsPage /> },
      { path: 'trigger', element: <TriggerPage /> },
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
  return (
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  );
}
