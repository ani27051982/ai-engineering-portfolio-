// Tests for the incidents page: listing with severity and status, status filter
// and failing dependency checks.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { readiness } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('IncidentsPage', () => {
  it('lists incidents with severity, status and hypothesis, and the backends', async () => {
    renderApp('/');
    const table = await screen.findByRole('table');
    const rows = within(table).getAllByRole('row');
    expect(rows).toHaveLength(3);
    expect(
      within(table).getByRole('link', { name: 'checkout 5xx ratio above 5% for 3 minutes' }),
    ).toHaveAttribute('href', '/incident/inc-d10505fc2e86');
    expect(within(table).getByText('awaiting approval')).toBeInTheDocument();
    expect(within(table).getByText('upstream outage on payment-provider')).toBeInTheDocument();
    expect(screen.getByText('model standin')).toBeInTheDocument();
    expect(
      screen.getByText(/deterministic rule-based model, not a language model/),
    ).toBeInTheDocument();
    expect(screen.getByText('Awaiting approval').nextElementSibling).toHaveTextContent('1');
  });

  it('filters by status', async () => {
    const { user } = renderApp('/');
    await screen.findByRole('table');
    await user.selectOptions(screen.getByLabelText('Status'), 'escalated');
    expect(await screen.findByText('No escalated incidents')).toBeInTheDocument();
  });

  it('lets the API filter and count, since a page holds only the newest incidents', async () => {
    const asked: (string | null)[] = [];
    server.events.on('request:start', ({ request }) => {
      const url = new URL(request.url);
      if (url.pathname === '/api/incidents') asked.push(url.searchParams.get('status'));
    });
    const { user } = renderApp('/');
    await screen.findByRole('table');
    expect(screen.getByText('Mitigated or resolved').nextElementSibling).toHaveTextContent('412');
    await user.selectOptions(screen.getByLabelText('Status'), 'escalated');
    expect(await screen.findByText('No escalated incidents')).toBeInTheDocument();
    expect(screen.getByText('Mitigated or resolved').nextElementSibling).toHaveTextContent('412');
    expect(asked).toEqual([null, 'escalated']);
    server.events.removeAllListeners();
  });

  it('shows failing dependency checks', async () => {
    server.use(
      http.get('/api/readyz', () =>
        HttpResponse.json(
          { ...readiness, ready: false, checks: { store: false, coordination: true } },
          { status: 503 },
        ),
      ),
    );
    renderApp('/');
    expect(await screen.findByText('not ready')).toBeInTheDocument();
    expect(screen.getByText('store down')).toBeInTheDocument();
    expect(screen.getByText('coordination ok')).toBeInTheDocument();
  });
});
