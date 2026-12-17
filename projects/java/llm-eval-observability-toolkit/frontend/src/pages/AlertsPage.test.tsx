// Tests for the alerts page: states, values against thresholds, labels and the
// state filter.
//
// Author: Animesh Kumar Dubey

import { screen } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { renderApp } from '../test/render';
import { server } from '../test/server';

describe('AlertsPage', () => {
  it('lists alerts with state, value against threshold and times', async () => {
    renderApp('/alerts');
    expect(await screen.findByText('docs-assistant-daily-budget')).toBeInTheDocument();
    expect(screen.getByText('1 firing')).toBeInTheDocument();
    expect(screen.getByText('0.2104 / 0.2')).toBeInTheDocument();
    expect(screen.getByText('app=invoice-extractor')).toBeInTheDocument();
    expect(screen.getByText('2026-12-01 09:06:00 UTC')).toBeInTheDocument();
  });

  it('filters by state', async () => {
    const { user } = renderApp('/alerts');
    await screen.findByText('docs-assistant-daily-budget');
    await user.selectOptions(screen.getByLabelText('State'), 'resolved');
    expect(await screen.findByText('1 alerts')).toBeInTheDocument();
    expect(screen.queryByText('docs-assistant-daily-budget')).not.toBeInTheDocument();
  });

  it('shows an empty state', async () => {
    server.use(http.get('/api/v1/alerts', () => HttpResponse.json({ alerts: [] })));
    renderApp('/alerts');
    expect(await screen.findByText('No alerts')).toBeInTheDocument();
  });
});
