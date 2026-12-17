// Root component that sets up the query client and routes for the MCP tool
// server admin UI.
//
// Author: Animesh Kumar Dubey

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createBrowserRouter, RouterProvider } from 'react-router';
import { Layout } from './components/Layout';
import { AuditPage } from './pages/AuditPage';
import { ClientsPage } from './pages/ClientsPage';
import { KeysPage } from './pages/KeysPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { OverviewPage } from './pages/OverviewPage';
import { PlaygroundPage } from './pages/PlaygroundPage';
import { RateLimitsPage } from './pages/RateLimitsPage';
import { ToolsPage } from './pages/ToolsPage';

const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: 1, staleTime: 2_000, refetchOnWindowFocus: true } },
});

const router = createBrowserRouter([
  {
    path: '/',
    element: <Layout />,
    children: [
      { index: true, element: <OverviewPage /> },
      { path: 'clients', element: <ClientsPage /> },
      { path: 'tools', element: <ToolsPage /> },
      { path: 'playground', element: <PlaygroundPage /> },
      { path: 'audit', element: <AuditPage /> },
      { path: 'rate-limits', element: <RateLimitsPage /> },
      { path: 'keys', element: <KeysPage /> },
      { path: '*', element: <NotFoundPage /> },
    ],
  },
]);

export function App() {
  return (
    <QueryClientProvider client={queryClient}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  );
}
