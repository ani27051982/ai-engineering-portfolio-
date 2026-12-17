// Tests for the orders page: listing with links, status filter tabs, empty and
// error states.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { orders } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { OrdersPage } from './OrdersPage';

describe('OrdersPage', () => {
  it('lists orders with status, saga state and total, linking to each order', async () => {
    mockApi({ 'GET /api/orders': { orders } });
    renderPage(<OrdersPage />, { path: '/orders', route: '/orders' });
    const table = await screen.findByRole('table', { name: 'Orders' });
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(3);
    expect(within(rows[1]!).getByRole('link', { name: 'ord-0000000b' })).toHaveAttribute(
      'href',
      '/orders/ord-0000000b',
    );
    expect(within(rows[1]!).getByText('AWAITING_HUMAN')).toBeInTheDocument();
    expect(within(rows[2]!).getByText('$227.00')).toBeInTheDocument();
  });

  it('asks the API for one status when a filter tab is chosen', async () => {
    const { calls } = mockApi({
      'GET /api/orders': (call: { path: string }) => ({
        orders: call.path.includes('completed') ? [orders[1]] : orders,
      }),
    });
    renderPage(<OrdersPage />, { path: '/orders', route: '/orders' });
    await screen.findByRole('table', { name: 'Orders' });
    await userEvent.click(screen.getByRole('tab', { name: 'completed' }));
    expect(
      await screen.findByRole('tab', { name: 'completed', selected: true }),
    ).toBeInTheDocument();
    expect(calls.map((c) => c.path)).toContain('/api/orders?status=completed&limit=100');
    expect(await screen.findAllByRole('row')).toHaveLength(2);
  });

  it('shows an empty state and an error state', async () => {
    mockApi({ 'GET /api/orders': { orders: [] } });
    const { unmount } = renderPage(<OrdersPage />, { path: '/orders', route: '/orders' });
    expect(await screen.findByText('No orders yet')).toBeInTheDocument();
    unmount();
    mockApi({ 'GET /api/orders': { status: 503, body: { status: 'unavailable' } } });
    renderPage(<OrdersPage />, { path: '/orders', route: '/orders' });
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is not reachable');
  });
});
