// Tests for the tool playground: tool listing, calls, bursts hitting rate
// limits and bad input.
//
// Author: Animesh Kumar Dubey

import { fireEvent, screen, within } from '@testing-library/react';
import userEvent from '@testing-library/user-event';
import { describe, expect, it } from 'vitest';
import { saveClientKey, setAdminKey } from '../lib/credentials';
import {
  ADMIN_KEY,
  OPS_KEY,
  audit,
  auditEntries,
  opsToolsList,
  rateLimitedResult,
  rateLimits,
  statusResult,
} from '../test/fixtures';
import { mockApi, renderPage, type RecordedCall } from '../test/utils';
import { PlaygroundPage } from './PlaygroundPage';

function mcpRoute(onCall: (call: RecordedCall) => unknown) {
  return (call: RecordedCall) => {
    const body = call.body as { method: string };
    return body.method === 'tools/list' ? opsToolsList : onCall(call);
  };
}

const FROM_OPS = { 'x-mcp-client': 'ops-assistant' };

describe('PlaygroundPage', () => {
  it('asks for a client key first', () => {
    mockApi({});
    renderPage(<PlaygroundPage />);
    expect(screen.getByText('No client API key is stored in this tab')).toBeInTheDocument();
  });

  it('lists the tools the key can see, prefills arguments and shows the result with its audit entry', async () => {
    saveClientKey('ops-assistant', OPS_KEY);
    setAdminKey(ADMIN_KEY);
    const { calls } = mockApi({
      'POST /api/mcp': mcpRoute(() => ({ status: 200, body: statusResult, headers: FROM_OPS })),
      'GET /api/admin/audit?limit=1': { ...audit, chain_length: 0, entries: [] },
      'GET /api/admin/audit?limit=500': { ...audit, entries: [auditEntries[2]] },
      'GET /api/admin/rate-limits': rateLimits,
    });
    const user = userEvent.setup();
    renderPage(<PlaygroundPage />, { path: '/playground', route: '/playground' });

    const toolSelect = await screen.findByLabelText('Tool');
    expect(
      within(toolSelect)
        .getAllByRole('option')
        .map((o) => o.textContent),
    ).toEqual(['get_service_status', 'summarize_incident']);
    expect(screen.getByLabelText('Arguments (JSON)')).toHaveValue(
      JSON.stringify({ service: 'shipment-api' }, null, 2),
    );

    await user.click(screen.getByRole('button', { name: 'Call tool' }));
    expect(await screen.findByLabelText('Tool result')).toHaveTextContent('"status": "degraded"');
    expect(screen.getByText('HTTP 200')).toBeInTheDocument();
    expect(screen.getByRole('table', { name: 'Response headers' })).toHaveTextContent(
      'application/json',
    );
    const call = calls.find((c) => (c.body as { method?: string } | null)?.method === 'tools/call');
    expect(call?.headers.authorization).toBe(`Bearer ${OPS_KEY}`);
    expect(screen.getByRole('table', { name: 'Audit entries of this run' })).toHaveTextContent(
      'billing-worker',
    );
    expect(screen.getAllByRole('meter')).toHaveLength(2);
  });

  it("shows only this run's entries and this client's buckets while other clients are active", async () => {
    saveClientKey('my label', OPS_KEY);
    setAdminKey(ADMIN_KEY);
    const mine = { ...auditEntries[2]!, seq: 8, args: { service: 'mine' } };
    const other = {
      ...auditEntries[1]!,
      seq: 9,
      tool: 'get_service_status',
      args: { service: 'theirs' },
    };
    const older = { ...auditEntries[2]!, seq: 7, args: { service: 'older' } };
    mockApi({
      'POST /api/mcp': mcpRoute(() => ({ status: 200, body: statusResult, headers: FROM_OPS })),
      'GET /api/admin/audit?limit=1': { ...audit, chain_length: 7, entries: [older] },
      'GET /api/admin/audit': { ...audit, chain_length: 9, entries: [other, mine, older] },
      'GET /api/admin/rate-limits': rateLimits,
    });
    const user = userEvent.setup();
    renderPage(<PlaygroundPage />, { path: '/playground', route: '/playground' });
    await screen.findByLabelText('Tool');
    await user.click(screen.getByRole('button', { name: 'Call tool' }));
    const table = await screen.findByRole('table', { name: 'Audit entries of this run' });
    expect(table).toHaveTextContent('mine');
    expect(table).not.toHaveTextContent('theirs');
    expect(table).not.toHaveTextContent('older');
    expect(screen.getByText('Buckets of ops-assistant')).toBeInTheDocument();
  });

  it('keeps the answers of a run that loses the connection, and the ones the admin API cannot explain', async () => {
    saveClientKey('ops-assistant', OPS_KEY);
    setAdminKey(ADMIN_KEY);
    let n = 0;
    mockApi({
      'POST /api/mcp': mcpRoute(() => {
        n += 1;
        if (n > 1) throw new TypeError('Failed to fetch');
        return { status: 200, body: statusResult, headers: FROM_OPS };
      }),
      'GET /api/admin/audit': { status: 503, body: { message: 'store is down' } },
    });
    const user = userEvent.setup();
    renderPage(<PlaygroundPage />, { path: '/playground', route: '/playground' });
    await screen.findByLabelText('Tool');
    fireEvent.change(screen.getByLabelText('Send it this many times'), { target: { value: '3' } });
    await user.click(screen.getByRole('button', { name: 'Call 3 times' }));
    expect(await screen.findByRole('alert')).toHaveTextContent(
      /Call 2 got no answer: The API is not reachable.*1 of 3 calls were answered/,
    );
    expect(n).toBe(2);
    expect(screen.getByLabelText('Tool result')).toHaveTextContent('"status": "degraded"');
    expect(screen.getByText(/could not be read: store is down/)).toBeInTheDocument();
  });

  it('sends a burst and shows the calls the bucket refused with their retry time', async () => {
    saveClientKey('ops-assistant', OPS_KEY);
    let n = 0;
    mockApi({
      'POST /api/mcp': mcpRoute(() => (++n <= 3 ? statusResult : rateLimitedResult)),
    });
    const user = userEvent.setup();
    renderPage(<PlaygroundPage />, {
      path: '/playground?tool=summarize_incident',
      route: '/playground',
    });
    await screen.findByLabelText('Tool');
    expect(screen.getByLabelText('Arguments (JSON)')).toHaveValue(
      JSON.stringify({ incident_id: 'INC-2042' }, null, 2),
    );
    const repeat = screen.getByLabelText('Send it this many times');
    fireEvent.change(repeat, { target: { value: '4' } });
    await user.click(screen.getByRole('button', { name: 'Call 4 times' }));
    const table = await screen.findByRole('table', { name: 'Calls in this run' });
    expect(within(table).getAllByText('ok')).toHaveLength(3);
    expect(within(table).getByText('rate_limited')).toBeInTheDocument();
    expect(within(table).getByText('18,809 ms')).toBeInTheDocument();
    expect(screen.getByRole('alert')).toHaveTextContent(
      'tool bucket of 3, refilling 0.05 per second',
    );
    expect(screen.getByText(/Store the admin key/)).toBeInTheDocument();
  });

  it('reports a refused key and invalid JSON arguments', async () => {
    saveClientKey('retired-bot', 'mcp_revoked_key_for_the_test_00000');
    mockApi({
      'POST /api/mcp': {
        status: 401,
        body: { error: 'unauthorized', message: 'Send Authorization: Bearer <api key>' },
      },
    });
    renderPage(<PlaygroundPage />, { path: '/playground', route: '/playground' });
    expect(await screen.findByRole('alert')).toHaveTextContent('tools/list was refused (HTTP 401)');
  });

  it('flags a hidden tool and blocks a call with arguments that are not JSON', async () => {
    saveClientKey('ops-assistant', OPS_KEY);
    mockApi({ 'POST /api/mcp': mcpRoute(() => statusResult) });
    const user = userEvent.setup();
    renderPage(<PlaygroundPage />, {
      path: '/playground?tool=create_incident_ticket',
      route: '/playground',
    });
    expect(await screen.findByText(/cannot see create_incident_ticket/)).toBeInTheDocument();
    const args = screen.getByLabelText('Arguments (JSON)');
    await user.clear(args);
    await user.type(args, 'not json');
    expect(screen.getByText(/Arguments are not valid JSON/)).toBeInTheDocument();
    expect(screen.getByRole('button', { name: 'Call tool' })).toBeDisabled();
  });
});
