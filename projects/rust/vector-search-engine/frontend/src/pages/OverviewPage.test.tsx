// Tests for the overview page: readiness, totals, missing key, anonymous access
// and a store outage.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { larkspur, readiness } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('OverviewPage', () => {
  it('shows readiness, the stand-in notice and totals over all collections', async () => {
    renderApp('/');
    expect(await screen.findByText('ready')).toBeInTheDocument();
    expect(screen.getByText('memory')).toBeInTheDocument();
    expect(screen.getByText('not configured')).toBeInTheDocument();
    expect(await screen.findByText('95')).toBeInTheDocument(); // 94 + 1 vectors
    expect(screen.getByText('186.7 KiB')).toBeInTheDocument(); // 190888 + 244 bytes
    expect(screen.getByText(/feature-hashing embedder, not a trained model/)).toBeInTheDocument();
  });

  it('points to Settings when the server wants an API key', async () => {
    renderApp('/', { apiKey: '' });
    expect(await screen.findByRole('alert')).toHaveTextContent(
      'missing or invalid API key. Set an API key in Settings.',
    );
  });

  it('works without a key when the server allows anonymous access', async () => {
    server.use(
      http.get('/api/v1/collections', ({ request }) =>
        request.headers.has('X-API-Key')
          ? HttpResponse.json(
              { error: { code: 'unexpected', message: 'no key expected' } },
              { status: 400 },
            )
          : HttpResponse.json({ collections: [larkspur] }),
      ),
    );
    renderApp('/', { apiKey: '' });
    expect(await screen.findByText('94')).toBeInTheDocument();
  });

  it('reports a store that is down', async () => {
    server.use(
      http.get('/api/readyz', () =>
        HttpResponse.json(
          {
            ...readiness,
            status: 'not_ready',
            store: { kind: 'postgres', ok: false, error: 'connection refused' },
          },
          { status: 503 },
        ),
      ),
    );
    renderApp('/');
    expect(await screen.findByText('not_ready')).toBeInTheDocument();
    expect(screen.getByText('error')).toHaveAttribute('title', 'connection refused');
  });
});
