// Root React component that sets up the query client and the routes: payments list and
// detail, ledger (trial balance, balances, postings) and reconciliation.
//
// Author: Animesh Kumar Dubey

import { QueryClientProvider, type QueryClient } from '@tanstack/react-query';
import { useState } from 'react';
import { createBrowserRouter, createMemoryRouter, Navigate, RouterProvider } from 'react-router';

import { Layout } from './components/Layout';
import { SessionGate } from './components/Session';
import { makeQueryClient } from './lib/queryClient';
import { LedgerPage } from './pages/LedgerPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { PaymentDetailPage } from './pages/PaymentDetailPage';
import { PaymentsPage } from './pages/PaymentsPage';
import { ReconciliationPage } from './pages/ReconciliationPage';

const routes = [
  {
    path: '/',
    element: (
      <SessionGate>
        <Layout />
      </SessionGate>
    ),
    children: [
      { index: true, element: <Navigate to="/payments" replace /> },
      { path: 'payments', element: <PaymentsPage /> },
      { path: 'payments/:id', element: <PaymentDetailPage /> },
      { path: 'ledger', element: <LedgerPage /> },
      // One optional segment keeps the page mounted when a run opens its report.
      { path: 'reconciliation/:id?', element: <ReconciliationPage /> },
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
