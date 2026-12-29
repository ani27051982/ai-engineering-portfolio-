// Root component that sets up the query client and the routes for every order
// console page.
//
// Author: Animesh Kumar Dubey

import { MutationCache, QueryCache, QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { createBrowserRouter, RouterProvider } from 'react-router';
import { ApiError } from './api/http';
import { keys } from './api/orders';
import { Layout } from './components/Layout';
import { Needs, SessionGate } from './components/Session';
import { AgentPage } from './pages/AgentPage';
import { DeadLettersPage } from './pages/DeadLettersPage';
import { MessagingPage } from './pages/MessagingPage';
import { NewOrderPage } from './pages/NewOrderPage';
import { NotFoundPage } from './pages/NotFoundPage';
import { OrderDetailPage } from './pages/OrderDetailPage';
import { OrdersPage } from './pages/OrdersPage';
import { OverviewPage } from './pages/OverviewPage';
import { ReviewsPage } from './pages/ReviewsPage';

/** Any request can be the one that finds out that the sign-in has ended. */
const onError = (error: Error) => {
  if (error instanceof ApiError && error.status === 401) queryClient.setQueryData(keys.me, 'ended');
};

/** Asking again helps when nobody answered or the server failed, not when the answer was no. */
const askAgain = (failures: number, error: Error) =>
  failures < 1 && !(error instanceof ApiError && error.status >= 400 && error.status < 500);

const queryClient: QueryClient = new QueryClient({
  queryCache: new QueryCache({ onError }),
  mutationCache: new MutationCache({ onError }),
  defaultOptions: { queries: { retry: askAgain, staleTime: 2_000, refetchOnWindowFocus: true } },
});

const router = createBrowserRouter([
  {
    path: '/',
    element: (
      <SessionGate>
        <Layout />
      </SessionGate>
    ),
    children: [
      { index: true, element: <OverviewPage /> },
      { path: 'orders', element: <OrdersPage /> },
      {
        path: 'orders/new',
        element: (
          <Needs role="order-desk">
            <NewOrderPage />
          </Needs>
        ),
      },
      { path: 'orders/:id', element: <OrderDetailPage /> },
      { path: 'agent', element: <AgentPage /> },
      {
        path: 'reviews',
        element: (
          <Needs role="reviewer">
            <ReviewsPage />
          </Needs>
        ),
      },
      {
        path: 'dead-letters',
        element: (
          <Needs role="operator">
            <DeadLettersPage />
          </Needs>
        ),
      },
      {
        path: 'messaging',
        element: (
          <Needs role="operator">
            <MessagingPage />
          </Needs>
        ),
      },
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
