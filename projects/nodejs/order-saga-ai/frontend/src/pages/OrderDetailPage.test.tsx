// Tests for the order detail page: saga timeline, compensations, agent
// decisions and missing orders.
//
// Author: Animesh Kumar Dubey

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render, screen, within } from '@testing-library/react';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes } from 'react-router';
import { describe, expect, it, vi } from 'vitest';
import { acceptedDecision, cancelledOrder, escalatedDecision, health } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { OrderDetailPage } from './OrderDetailPage';
import { OverviewPage } from './OverviewPage';

describe('OrderDetailPage', () => {
  it('shows the saga timeline with failed steps and compensations, and the cancel reason', async () => {
    mockApi({
      'GET /api/orders/ord-0000000e': { ...cancelledOrder, placedBy: 'olga' },
      'GET /api/agent/decisions': { decisions: [] },
    });
    renderPage(<OrderDetailPage />, { path: '/orders/ord-0000000e', route: '/orders/:id' });
    const timeline = await screen.findByRole('list', { name: 'Saga timeline' });
    expect(within(timeline).getAllByRole('listitem')).toHaveLength(8);
    expect(within(timeline).getAllByText('compensation')).toHaveLength(4);
    expect(within(timeline).getByText('step failed')).toBeInTheDocument();
    expect(screen.getByText('Placed by').nextSibling).toHaveTextContent('olga');
    expect(screen.getByText('step failed: CreateShipment was dead-lettered')).toBeInTheDocument();
    expect(
      screen.getByText('Compensated in reverse order: VoidPayment, then ReleaseInventory.'),
    ).toBeInTheDocument();
    expect(screen.queryByText(/refreshing every 2 s/)).not.toBeInTheDocument();
  });

  it("shows the agent's proposal, the action the guardrails allowed and their reasons for this order", async () => {
    const onHold = {
      ...cancelledOrder,
      id: 'ord-0000000d',
      status: 'on_hold' as const,
      saga: { ...cancelledOrder.saga, state: 'AWAITING_HUMAN' as const, cancelReason: null },
    };
    mockApi({
      'GET /api/orders/ord-0000000d': onHold,
      'GET /api/agent/decisions': { decisions: [escalatedDecision] },
    });
    renderPage(<OrderDetailPage />, { path: '/orders/ord-0000000d', route: '/orders/:id' });
    const card = await screen.findByRole('article', { name: 'Decision ord-0000000d-issue-1' });
    expect(within(card).getByText('escalated by guardrails')).toBeInTheDocument();
    expect(within(card).getByText('ship partial')).toBeInTheDocument();
    expect(within(card).getByText('escalate to human')).toBeInTheDocument();
    expect(within(card).getByText('low_confidence')).toBeInTheDocument();
    expect(within(card).getByText('stand-in, not a model')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Open the review queue' })).toBeInTheDocument();
    expect(screen.getByText(/refreshing every 2 s/)).toBeInTheDocument();
  });

  it('says so when the order does not exist', async () => {
    mockApi({
      'GET /api/orders/ord-missing': { status: 404, body: { error: 'order not found' } },
      'GET /api/agent/decisions': { decisions: [] },
    });
    renderPage(<OrderDetailPage />, { path: '/orders/ord-missing', route: '/orders/:id' });
    expect(await screen.findByText('Order ord-missing was not found')).toBeInTheDocument();
  });

  it('is not misled by the shorter list another page has cached', async () => {
    const { calls } = mockApi({
      'GET /api/orders/ord-0000000d': { ...cancelledOrder, id: 'ord-0000000d' },
      'GET /api/status': health,
      'GET /api/orders?limit=200': { orders: [] },
      'GET /api/agent/decisions?limit=5': { decisions: [acceptedDecision] },
      'GET /api/agent/decisions?orderId=ord-0000000d&limit=200': { decisions: [escalatedDecision] },
    });
    // One cache for both pages, as in the app; what it holds counts as fresh.
    const client = new QueryClient({ defaultOptions: { queries: { staleTime: Infinity } } });
    const at = (page: ReactElement, path: string, route: string) => (
      <QueryClientProvider client={client}>
        <MemoryRouter initialEntries={[path]}>
          <Routes>
            <Route path={route} element={page} />
          </Routes>
        </MemoryRouter>
      </QueryClientProvider>
    );
    const overview = render(at(<OverviewPage />, '/', '/'));
    await screen.findByRole('link', { name: /ord-0000000c/ });
    overview.unmount();
    render(at(<OrderDetailPage />, '/orders/ord-0000000d', '/orders/:id'));
    expect(
      await screen.findByRole('article', { name: 'Decision ord-0000000d-issue-1' }),
    ).toBeInTheDocument();
    expect(calls.map((c) => c.path)).toContain(
      '/api/agent/decisions?orderId=ord-0000000d&limit=200',
    );
  });

  it('marks a cancelled shipment as compensation, and says when the cancellation is stuck', async () => {
    const errors = vi.spyOn(console, 'error');
    const line = cancelledOrder.lines[0]!;
    mockApi({
      'GET /api/orders/ord-0000000e': {
        ...cancelledOrder,
        status: 'on_hold',
        lines: [line, line],
        saga: { ...cancelledOrder.saga, state: 'COMPENSATING' },
        timeline: [
          {
            ...cancelledOrder.timeline[0]!,
            type: 'CancelShipment',
            messageId: 'm9',
          },
        ],
      },
      'GET /api/agent/decisions': { decisions: [] },
    });
    renderPage(<OrderDetailPage />, { path: '/orders/ord-0000000e', route: '/orders/:id' });
    expect(await screen.findByText(/The cancellation is stuck/)).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Replay it' })).toHaveAttribute(
      'href',
      '/dead-letters',
    );
    expect(screen.getByText('compensation')).toBeInTheDocument();
    // Two lines with one SKU are two rows, without a duplicate key warning.
    expect(
      within(screen.getByRole('table', { name: 'Order lines' })).getAllByText('BOTTLE-1L'),
    ).toHaveLength(2);
    expect(errors).not.toHaveBeenCalled();
  });
});
