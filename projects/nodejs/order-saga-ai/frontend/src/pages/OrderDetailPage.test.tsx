// Tests for the order detail page: saga timeline, compensations, agent
// decisions and missing orders.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it } from 'vitest';
import { cancelledOrder, escalatedDecision } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { OrderDetailPage } from './OrderDetailPage';

describe('OrderDetailPage', () => {
  it('shows the saga timeline with failed steps and compensations, and the cancel reason', async () => {
    mockApi({
      'GET /api/orders/ord-0000000e': cancelledOrder,
      'GET /api/agent/decisions': { decisions: [] },
    });
    renderPage(<OrderDetailPage />, { path: '/orders/ord-0000000e', route: '/orders/:id' });
    const timeline = await screen.findByRole('list', { name: 'Saga timeline' });
    expect(within(timeline).getAllByRole('listitem')).toHaveLength(8);
    expect(within(timeline).getAllByText('compensation')).toHaveLength(4);
    expect(within(timeline).getByText('step failed')).toBeInTheDocument();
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
});
