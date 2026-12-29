// Tests for the overview page: readiness wiring, stand-in notice, tenant stats
// and failing dependencies.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('OverviewPage', () => {
  it('shows the wiring from /readyz, the stand-in notice and the tenant stats', async () => {
    renderApp('/');
    expect(await screen.findByText('Offline stand-ins in use.')).toBeInTheDocument();
    expect(screen.getByText('extractive-stand-in', { selector: 'dd' })).toBeInTheDocument();
    const stats = await screen.findByText('Documents', { selector: 'dt' });
    expect(within(stats.parentElement as HTMLElement).getByText('35')).toBeInTheDocument();
    expect(screen.getByText('167')).toBeInTheDocument();
    expect(screen.getByText('ready')).toBeInTheDocument();
  });

  it('asks for an API key instead of loading tenant data without one', async () => {
    renderApp('/', { apiKey: '' });
    expect(await screen.findByText(/to see this tenant's documents/)).toBeInTheDocument();
    expect(screen.getAllByText(/No API key/).length).toBeGreaterThan(0);
  });

  it('reports a failing dependency', async () => {
    server.use(
      http.get('/api/readyz', () =>
        HttpResponse.json(
          {
            status: 'not ready',
            checks: { store: 'error', redis: 'ok' },
            info: { store: 'postgres', generator: 'openai:gpt-4o-mini' },
          },
          { status: 503 },
        ),
      ),
    );
    renderApp('/');
    expect(await screen.findByText('not ready')).toHaveClass('text-red-700');
    expect(screen.getByText('error')).toBeInTheDocument();
    expect(screen.queryByText('Offline stand-ins in use.')).not.toBeInTheDocument();
  });

  it('warns when only an optional dependency fails', async () => {
    server.use(
      http.get('/api/readyz', () =>
        HttpResponse.json({
          status: 'degraded',
          checks: { store: 'ok', redis: 'error' },
          info: { store: 'postgres' },
        }),
      ),
    );
    renderApp('/');
    expect(await screen.findByText('degraded')).toHaveClass('text-amber-800');
    expect(screen.getByText(/Questions are still answered/)).toBeInTheDocument();
  });

  it('says so when the API is not reachable', async () => {
    server.use(http.get('/api/readyz', () => HttpResponse.error()));
    renderApp('/');
    expect(await screen.findByRole('alert')).toHaveTextContent(/not reachable/);
  });
});
