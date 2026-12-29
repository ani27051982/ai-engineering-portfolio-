// Tests for the dashboard: totals, charts with table views, filters, empty
// range and missing key.
//
// Author: Animesh Kumar Dubey

import { fireEvent, screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { decisionPage, stats, upstreams } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('DashboardPage', () => {
  it('shows totals, latency, cost and the stand-in notice', async () => {
    renderApp('/');
    expect(await screen.findByText('Decisions over time')).toBeInTheDocument();
    const tiles = screen.getByText('Blocked', { selector: 'dt' }).closest('dl') as HTMLElement;
    expect(within(tiles).getByText('5')).toBeInTheDocument(); // 1 + 2 + 2
    expect(within(tiles).getAllByText('40.0%')).toHaveLength(2); // blocked and redacted
    expect(within(tiles).getByText('1 ms / 75 ms')).toBeInTheDocument();
    // 0.000152 + 0.0000875 + 0.000057
    expect(within(tiles).getByText('$0.00030')).toBeInTheDocument();
    expect(await screen.findByText(/Offline stand-in\./)).toBeInTheDocument();
    expect(screen.getByText('source: memory')).toBeInTheDocument();
  });

  it('draws the time series with a legend and a table view of the same numbers', async () => {
    const { user } = renderApp('/');
    const card = (await screen.findByText('Decisions over time')).closest('section') as HTMLElement;
    const legend = within(card).getByRole('list', { name: 'Legend' });
    expect(within(legend).getByText('Redacted')).toBeInTheDocument();
    expect(within(card).getAllByTestId('bucket-hit')).toHaveLength(30);
    await user.click(within(card).getByRole('button', { name: 'table' }));
    const rows = within(card).getAllByRole('row');
    expect(rows).toHaveLength(2); // header + the one non-empty interval
    expect(
      within(rows[1] as HTMLElement)
        .getAllByRole('cell')
        .map((c) => c.textContent),
    ).toEqual(expect.arrayContaining(['1', '2', '2', '0']));
  });

  it('shows every outcome of an interval on hover and with the arrow keys', async () => {
    renderApp('/');
    const card = (await screen.findByText('Decisions over time')).closest('section') as HTMLElement;
    const hits = within(card).getAllByTestId('bucket-hit');
    fireEvent.pointerEnter(hits[29] as Element);
    const tip = within(card).getByRole('tooltip');
    expect(within(tip).getByText('Blocked')).toBeInTheDocument();
    expect(within(tip).getAllByText('2')).toHaveLength(2);
    const chart = within(card).getByLabelText(/Decisions over time by outcome/);
    fireEvent.keyDown(chart, { key: 'Escape' });
    expect(within(card).queryByRole('tooltip')).not.toBeInTheDocument();
    fireEvent.keyDown(chart, { key: 'ArrowLeft' });
    expect(within(card).getByRole('tooltip')).toBeInTheDocument();
  });

  it('lists policies, tenants by cost and block reasons linked to the log', async () => {
    renderApp('/');
    expect(await screen.findByRole('list', { name: 'Decisions by policy' })).toBeInTheDocument();
    const cost = screen.getByRole('list', { name: 'Cost by tenant' });
    expect(within(cost).getByLabelText('ticket-triage: $0.00015')).toBeInTheDocument();
    const reason = screen.getByRole('link', { name: /Prompt injection/ });
    expect(reason).toHaveAttribute('href', expect.stringMatching(/reason=prompt_injection/));
  });

  it('links a reason to the log of the same tenant and time range', async () => {
    const seen: string[] = [];
    server.use(
      http.get('/api/admin/decisions', ({ request }) => {
        seen.push(new URL(request.url).search);
        return HttpResponse.json(decisionPage);
      }),
    );
    const { user } = renderApp('/');
    await screen.findByRole('option', { name: 'acme-support' });
    await user.selectOptions(screen.getByLabelText('Tenant'), 'acme-support');
    await user.click(await screen.findByRole('link', { name: /Prompt injection/ }));
    await screen.findByText('5 decisions');
    const query = new URLSearchParams(seen[0]);
    expect(query.get('tenant')).toBe('acme-support');
    expect(query.get('reason')).toBe('prompt_injection');
    expect(new Date(query.get('since') ?? '').getTime()).toBe(new Date(stats.since).getTime());
  });

  it('asks the API again for the selected range and tenant', async () => {
    const seen: string[] = [];
    server.use(
      http.get('/api/admin/stats', ({ request }) => {
        seen.push(new URL(request.url).search);
        return HttpResponse.json(stats);
      }),
    );
    const { user } = renderApp('/');
    await screen.findByText('Decisions over time');
    await user.selectOptions(screen.getByLabelText('Time range'), 'Last 7 days');
    await user.selectOptions(await screen.findByLabelText('Tenant'), 'acme-support');
    await screen.findByText('Decisions over time');
    expect(seen).toContain('?hours=24');
    expect(seen).toContain('?hours=168');
    expect(seen).toContain('?hours=168&tenant=acme-support');
  });

  it('says when nothing happened in the range', async () => {
    server.use(
      http.get('/api/admin/stats', () =>
        HttpResponse.json({
          ...stats,
          buckets: [],
          by_policy: [],
          cost_by_tenant: [],
          reasons: {},
          totals: { allowed: 0, redacted: 0, blocked: 0, error: 0 },
        }),
      ),
    );
    renderApp('/');
    expect(await screen.findByText('No decisions in this time range')).toBeInTheDocument();
  });

  it('hides the stand-in notice when a real provider is available', async () => {
    server.use(
      http.get('/api/admin/upstreams', () =>
        HttpResponse.json({
          items: upstreams.items.map((u) => (u.id === 'openai' ? { ...u, available: true } : u)),
        }),
      ),
    );
    renderApp('/');
    expect(await screen.findAllByText('available')).toHaveLength(2); // openai and the stand-in
    expect(screen.queryByText(/Offline stand-in\./)).not.toBeInTheDocument();
  });

  it('points to Settings when the admin key is missing', async () => {
    renderApp('/', { apiKey: '' });
    const alerts = await screen.findAllByRole('alert');
    expect(alerts[0]).toHaveTextContent(
      'admin key required (Authorization: Bearer). Set the admin key in Settings.',
    );
    expect(screen.getByText('No admin key set')).toBeInTheDocument();
  });
});
