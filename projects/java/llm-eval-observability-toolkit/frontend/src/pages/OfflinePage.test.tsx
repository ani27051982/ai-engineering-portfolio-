// Tests for the offline runs page: the runs table and the gate verdict between
// the pro baseline and a candidate.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('OfflinePage', () => {
  it('lists runs and compares the pro baseline with the other run', async () => {
    let asked = '';
    server.use(
      http.get('/api/v1/offline/compare', ({ request }) => {
        asked = new URL(request.url).search;
        return undefined; // fall through to the default handler
      }),
    );
    renderApp('/offline');
    expect(await screen.findByText('45 / 48')).toBeInTheDocument();
    expect(screen.getAllByText('$0.001395').length).toBeGreaterThan(0);
    expect(
      await screen.findByText('gate failed: pass_rate, evaluator:json_schema'),
    ).toBeInTheDocument();
    expect(asked).toBe('?baseline=offline-pro&candidate=offline-lite');
    expect(screen.getByText('-18.8 pts')).toBeInTheDocument();
    expect(screen.getByText('-94.1%')).toBeInTheDocument();
    expect(screen.getAllByText('regressed')).toHaveLength(2);
  });

  it('explains how to store runs when there are none', async () => {
    server.use(http.get('/api/v1/offline/runs', () => HttpResponse.json({ runs: [] })));
    renderApp('/offline');
    expect(await screen.findByText('No offline runs stored')).toBeInTheDocument();
  });

  it('shows the 404 page for unknown paths', async () => {
    renderApp('/nowhere');
    expect(await screen.findByText('Page not found')).toBeInTheDocument();
  });
});
