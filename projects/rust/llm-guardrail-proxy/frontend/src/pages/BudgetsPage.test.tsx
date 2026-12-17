// Tests for the budgets page: tenant usage against limits and the per-instance
// memory warning.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { budgets } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('BudgetsPage', () => {
  it('shows day and month usage against the limits for each tenant', async () => {
    renderApp('/budgets');
    const card = (await screen.findByText('ticket-triage')).closest('section') as HTMLElement;
    const meters = within(card).getAllByRole('meter');
    expect(meters).toHaveLength(2);
    expect(meters[0]).toHaveAttribute('aria-valuenow', '174');
    expect(meters[0]).toHaveAttribute('aria-valuemax', '500000');
    expect(within(card).getByText('174 of 500,000 tokens (<0.1%)')).toBeInTheDocument();
    expect(within(card).getByText('Rate limit 10 requests/s, burst 20')).toBeInTheDocument();
  });

  it('warns that in-memory limits are per instance', async () => {
    renderApp('/budgets');
    expect(
      await screen.findByText(/Limits are kept in this proxy instance only/),
    ).toBeInTheDocument();
  });

  it('shows the Redis backend without the warning', async () => {
    server.use(
      http.get('/api/admin/budgets', () =>
        HttpResponse.json({
          ...budgets,
          backend: 'redis',
          items: budgets.items.map((i) => ({
            ...i,
            usage: { ...i.usage, backend: 'redis', day_used: 190_000 },
            day_ratio: 0.95,
          })),
        }),
      ),
    );
    renderApp('/budgets');
    expect(await screen.findByText('backend: redis')).toBeInTheDocument();
    expect(
      screen.queryByText(/Limits are kept in this proxy instance only/),
    ).not.toBeInTheDocument();
    expect(screen.getAllByText(/95\.0%/)).toHaveLength(3);
  });
});
