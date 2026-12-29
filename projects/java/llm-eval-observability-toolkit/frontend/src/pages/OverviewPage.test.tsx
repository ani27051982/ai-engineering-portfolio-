// Tests for the overview page: totals, per-group rows, evaluator badges,
// switching the grouping and an unreachable API.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { summaryByModel } from '../test/fixtures';
import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('OverviewPage', () => {
  it('shows totals and one row per model with evaluator pass rates', async () => {
    renderApp('/');
    const requests = await screen.findByText('Requests', { selector: 'dt' });
    expect(within(requests.parentElement as HTMLElement).getByText('1,440')).toBeInTheDocument();
    const worst = screen.getByText('Worst p95', { selector: 'dt' });
    expect(within(worst.parentElement as HTMLElement).getByText('3.78 s')).toBeInTheDocument();
    const lite = screen.getByTestId('group-standin-lite');
    expect(within(lite).getByText('llm_judge 70.0%')).toBeInTheDocument();
    expect(within(lite).getByText('0.8%')).toBeInTheDocument();
    expect(
      within(screen.getByTestId('group-standin-pro')).getByText('(2 unpriced)'),
    ).toBeInTheDocument();
    expect(screen.getByText('ready')).toBeInTheDocument();
  });

  it('shows no cost when nothing is priced and says how many requests are missing', async () => {
    const cost = async () => {
      const tile = await screen.findByText('Cost', { selector: 'dt' });
      return tile.parentElement as HTMLElement;
    };
    const { unmount } = renderApp('/');
    expect(within(await cost()).getByText('2 requests unpriced')).toBeInTheDocument();
    unmount();
    const groups = summaryByModel.groups.map((g) => ({
      ...g,
      cost_usd: null,
      unpriced_requests: g.requests,
    }));
    server.use(
      http.get('/api/v1/metrics/summary', () => HttpResponse.json({ ...summaryByModel, groups })),
    );
    renderApp('/');
    expect(within(await cost()).getByText('-')).toBeInTheDocument();
    expect(within(await cost()).getByText('1,440 requests unpriced')).toBeInTheDocument();
  });

  it('regroups by route', async () => {
    const { user } = renderApp('/');
    await screen.findByTestId('group-standin-lite');
    await user.click(screen.getByRole('button', { name: 'route' }));
    expect(await screen.findByTestId('group-extract.invoice')).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'route' })).toHaveAttribute('aria-pressed', 'true');
  });

  it('says so when the API is not reachable', async () => {
    server.use(http.get('/api/v1/metrics/summary', () => HttpResponse.error()));
    renderApp('/');
    expect(await screen.findByRole('alert')).toHaveTextContent(/cannot be reached/);
  });
});
