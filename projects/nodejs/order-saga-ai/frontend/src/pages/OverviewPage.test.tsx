// Tests for the overview page: health counters, status counts, latest decisions
// and offline API.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { acceptedDecision, health, orders } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { OverviewPage } from './OverviewPage';

describe('OverviewPage', () => {
  it('shows health counters, the stand-in label, status counts and the latest decisions', async () => {
    mockApi({
      'GET /api/health': health,
      'GET /api/orders': { orders },
      'GET /api/agent/decisions': { decisions: [acceptedDecision] },
    });
    renderPage(<OverviewPage />);
    expect(await screen.findByText('Open reviews')).toBeInTheDocument();
    expect(screen.getByText('Stand-in: rule-based stand-in (not a model)')).toBeInTheDocument();
    expect(screen.getByText('Database queue (offline)')).toBeInTheDocument();
    const recent = await screen.findByRole('table', { name: 'Recent orders' });
    expect(within(recent).getAllByRole('row')).toHaveLength(3);
    expect(await screen.findByRole('link', { name: 'ord-0000000c-issue-1' })).toBeInTheDocument();
  });

  it('shows a clear error when the backend is offline', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => Promise.reject(new TypeError('Failed to fetch'))),
    );
    renderPage(<OverviewPage />);
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is not reachable');
    expect(screen.getByRole('button', { name: 'Retry' })).toBeInTheDocument();
  });

  it('invites the user to place an order when there are none', async () => {
    mockApi({
      'GET /api/health': health,
      'GET /api/orders': { orders: [] },
      'GET /api/agent/decisions': { decisions: [] },
    });
    renderPage(<OverviewPage />);
    expect(await screen.findByText('No orders yet')).toBeInTheDocument();
    expect(screen.getByRole('link', { name: 'Place a synthetic order' })).toHaveAttribute(
      'href',
      '/orders/new',
    );
  });
});
