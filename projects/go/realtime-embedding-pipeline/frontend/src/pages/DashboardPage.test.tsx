// Tests for the dashboard page: stats, stand-in notice, no reporting instances,
// missing key and offline API.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { stats } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('DashboardPage', () => {
  it('shows throughput, lag percentiles and the dead letter count', async () => {
    renderApp('/');
    expect(await screen.findByText('Lag p50')).toBeInTheDocument();
    const tile = (label: string) =>
      screen.getByText(label, { selector: 'dt' }).closest('div') as HTMLElement;
    expect(within(tile('Throughput')).getByText('115/s')).toBeInTheDocument();
    expect(within(tile('Lag p50')).getByText('667 ms')).toBeInTheDocument();
    expect(within(tile('Lag p95')).getByText('1.77 s')).toBeInTheDocument();
    expect(within(tile('Lag p99')).getByText('1.81 s')).toBeInTheDocument();
    expect(within(tile('Dead letters')).getByText('2')).toBeInTheDocument();
    expect(screen.getByRole('img', { name: /events per second/i })).toBeInTheDocument();
  });

  it('says which parts are offline stand-ins', async () => {
    renderApp('/');
    const note = await screen.findByRole('note');
    expect(note).toHaveTextContent('hashing-stand-in-384');
    expect(note).toHaveTextContent('rules-stand-in');
    expect(note).toHaveTextContent('extractive-stand-in');
  });

  it('explains when no pipeline instance reports', async () => {
    server.use(
      http.get('/api/v1/stats', () =>
        HttpResponse.json({
          ...stats,
          pipeline: { ...stats.pipeline, instances: 0, series: [] },
          info: { ...stats.info, stats_source: 'redis' },
        }),
      ),
    );
    renderApp('/');
    expect(
      await screen.findByText('No pipeline instance has reported in the last 30 seconds.'),
    ).toBeInTheDocument();
  });

  it('asks for an API key when the API answers 401', async () => {
    renderApp('/', { apiKey: '' });
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('Set an API key in Settings');
    expect(screen.getByRole('link', { name: /no api key/i })).toBeInTheDocument();
  });

  it('says so when the backend is offline', async () => {
    server.use(http.get('/api/v1/stats', () => HttpResponse.error()));
    renderApp('/');
    expect(await screen.findByRole('alert')).toHaveTextContent(/not reachable/);
  });
});
