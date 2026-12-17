// Tests for the overview page: health report, recent calls with outcomes and
// API not reachable.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { describe, expect, it, vi } from 'vitest';
import { setAdminKey } from '../lib/credentials';
import { ADMIN_KEY, audit, health } from '../test/fixtures';
import { mockApi, renderPage } from '../test/utils';
import { OverviewPage } from './OverviewPage';

describe('OverviewPage', () => {
  it('shows the health report and asks for an admin key before reading the audit log', async () => {
    const { calls } = mockApi({ 'GET /api/health': health });
    renderPage(<OverviewPage />);
    expect(await screen.findByText('tidewell-ops-mcp')).toBeInTheDocument();
    expect(screen.getByText('stand-in')).toBeInTheDocument();
    expect(screen.getByText(/stub-summariser: fixed rules, not a model/)).toBeInTheDocument();
    expect(screen.getByText(/KAFKA_ENABLED is off/)).toBeInTheDocument();
    expect(screen.getByText('An admin key is needed for this page')).toBeInTheDocument();
    expect(calls.every((c) => !c.path.startsWith('/api/admin'))).toBe(true);
  });

  it('lists recent calls and counts their outcomes with the admin key', async () => {
    setAdminKey(ADMIN_KEY);
    const { calls } = mockApi({
      'GET /api/health': health,
      'GET /api/admin/audit?limit=100': audit,
    });
    renderPage(<OverviewPage />);
    const table = await screen.findByRole('table', { name: 'Recent tool calls' });
    expect(within(table).getAllByRole('row')).toHaveLength(4);
    expect(within(table).getByText('tool_bucket')).toBeInTheDocument();
    expect(screen.getByText(/Outcomes of the last 3 calls/)).toBeInTheDocument();
    const adminCall = calls.find((c) => c.path.startsWith('/api/admin'));
    expect(adminCall?.headers.authorization).toBe(`Bearer ${ADMIN_KEY}`);
  });

  it('says the API is not reachable instead of showing numbers', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => Promise.reject(new TypeError('Failed to fetch'))),
    );
    renderPage(<OverviewPage />);
    expect(await screen.findByRole('alert')).toHaveTextContent('The API is not reachable');
  });
});
