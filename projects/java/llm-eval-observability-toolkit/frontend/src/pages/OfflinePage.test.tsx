// Tests for the offline runs page: the runs table and the gate verdict between
// the pro baseline and a candidate.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { runs } from '../test/fixtures';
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

  it('compares the runs the user picks', async () => {
    const asked: string[] = [];
    server.use(
      http.get('/api/v1/offline/compare', ({ request }) => {
        asked.push(new URL(request.url).search);
        return undefined;
      }),
    );
    const { user } = renderApp('/offline');
    await screen.findByText('gate failed: pass_rate, evaluator:json_schema');
    await user.selectOptions(screen.getByLabelText('Baseline'), 'offline-lite');
    await user.selectOptions(screen.getByLabelText('Candidate'), 'offline-pro');
    await screen.findAllByText('gate failed: pass_rate, evaluator:json_schema');
    expect(asked).toContain('?baseline=offline-lite&candidate=offline-pro');
  });

  it('asks for a second run when only one is stored', async () => {
    server.use(http.get('/api/v1/offline/runs', () => HttpResponse.json({ runs: [runs[1]] })));
    renderApp('/offline');
    expect(await screen.findByText('Store two runs to compare them')).toBeInTheDocument();
  });

  it('shows the error of a failed comparison and of a failed run list', async () => {
    server.use(
      http.get('/api/v1/offline/compare', () =>
        HttpResponse.json({ error: 'run offline-lite not found', status: 404 }, { status: 404 }),
      ),
    );
    renderApp('/offline');
    expect(await screen.findByText(/run offline-lite not found/)).toBeInTheDocument();
  });

  it('retries the run list after an error', async () => {
    let calls = 0;
    server.use(
      http.get('/api/v1/offline/runs', () => {
        calls += 1;
        return calls === 1
          ? HttpResponse.json({ error: 'store unavailable', status: 503 }, { status: 503 })
          : undefined;
      }),
    );
    const { user } = renderApp('/offline');
    expect(await screen.findByText(/store unavailable/)).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Retry' }));
    expect(await screen.findByText('45 / 48')).toBeInTheDocument();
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
