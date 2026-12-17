// Tests for the incident page: trace replay, approvals, refused keys, audit
// chain, injection flags and 404.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { approved, auditApproved, awaiting, traceBody } from '../test/fixtures';
import { renderApp } from '../test/render';
import { KEY, server, sseResponse } from '../test/server';

const ID = awaiting.incident.id;

describe('IncidentPage', () => {
  it('replays the agent trace from the SSE stream and shows the summary', async () => {
    renderApp(`/incident/${ID}`);
    const trace = await screen.findByRole('list', { name: 'Agent trace' });
    await waitFor(() => {
      expect(within(trace).getAllByRole('listitem')).toHaveLength(6);
    });
    expect(within(trace).getByText('Investigator')).toBeInTheDocument();
    expect(
      within(trace).getByText('hypothesis upstream_outage on payment-provider (0.90)'),
    ).toBeInTheDocument();
    expect(within(trace).getByText('waiting for approval')).toBeInTheDocument();
    expect((await screen.findByText('stream closed')).parentElement).toHaveTextContent(
      'stream closed run awaiting approval',
    );
    expect(screen.getByText('confidence 0.90')).toBeInTheDocument();
    expect(screen.getByText('blast radius 4')).toBeInTheDocument();
  });

  it('approves the pending action with the key from Settings and follows the resumed run', async () => {
    let body: unknown;
    let key: string | null = null;
    let decided = false;
    server.use(
      http.post(`/api/incidents/${ID}/approvals`, async ({ request }) => {
        body = await request.json();
        key = request.headers.get('X-API-Key');
        decided = true;
        return HttpResponse.json({
          approval: { ...awaiting.pending_approval, status: 'approved' },
          resuming_run: awaiting.run?.id,
        });
      }),
      http.get(`/api/incidents/${ID}`, () => HttpResponse.json(decided ? approved : awaiting)),
      http.get(`/api/incidents/${ID}/stream`, () =>
        sseResponse(
          traceBody(decided ? approved : awaiting, decided ? 'mitigated' : 'awaiting_approval'),
        ),
      ),
    );
    const { user } = renderApp(`/incident/${ID}`);
    const panel = await screen.findByRole('region', { name: 'Pending approval' });
    expect(within(panel).getByText('failover_dependency')).toBeInTheDocument();
    expect(within(panel).getByText('risk high')).toBeInTheDocument();
    expect(within(panel).getByText('payments is tier 1: risk raised to high')).toBeInTheDocument();
    const approve = within(panel).getByRole('button', { name: 'Approve and execute' });
    expect(approve).toBeDisabled();
    await user.type(within(panel).getByLabelText('Approver'), 'alice');
    await user.type(
      within(panel).getByLabelText(/Reason/),
      'provider status page confirms the outage',
    );
    await user.click(approve);

    await waitFor(
      () => {
        expect(
          within(screen.getByRole('list', { name: 'Agent trace' })).getAllByRole('listitem'),
        ).toHaveLength(10);
      },
      { timeout: 3000 },
    );
    expect(screen.queryByRole('region', { name: 'Pending approval' })).not.toBeInTheDocument();
    expect(
      screen.getByText('payments now calls payment-provider-b instead of payment-provider'),
    ).toBeInTheDocument();
    expect(key).toBe(KEY);
    expect(body).toEqual({
      decision: 'approve',
      approver: 'alice',
      reason: 'provider status page confirms the outage',
    });
    expect(sessionStorage.getItem('incident-command.approver')).toBe('alice');
  });

  it('explains a refused approver key', async () => {
    server.use(
      http.post(`/api/incidents/${ID}/approvals`, () =>
        HttpResponse.json({ detail: 'missing or invalid X-API-Key' }, { status: 401 }),
      ),
    );
    const { user } = renderApp(`/incident/${ID}`, { apiKey: '' });
    const panel = await screen.findByRole('region', { name: 'Pending approval' });
    expect(within(panel).getByText(/Needs an approver key/)).toBeInTheDocument();
    await user.type(within(panel).getByLabelText('Approver'), 'bob');
    await user.type(within(panel).getByLabelText(/Reason/), 'not now');
    await user.click(within(panel).getByRole('button', { name: 'Reject and escalate' }));
    expect(await within(panel).findByRole('alert')).toHaveTextContent(
      'Set a key from APPROVER_API_KEYS in Settings',
    );
  });

  it('shows the audit log with the chain verification and the postmortem', async () => {
    server.use(http.get(`/api/incidents/${ID}`, () => HttpResponse.json(approved)));
    const { user } = renderApp(`/incident/${ID}`);
    await user.click(await screen.findByRole('tab', { name: 'Audit log' }));
    expect(await screen.findByText('Hash chain verified.')).toBeInTheDocument();
    expect(screen.getByText(/20 entries verified/)).toBeInTheDocument();
    const rows = within(screen.getByRole('table')).getAllByRole('row');
    expect(rows).toHaveLength(auditApproved.entries.length + 1);
    expect(screen.getByText('human:alice (key 816053a9)')).toBeInTheDocument();

    await user.click(screen.getByRole('tab', { name: 'Postmortem' }));
    expect(screen.getByRole('heading', { name: `Postmortem draft: ${ID}` })).toBeInTheDocument();
    expect(screen.getByRole('heading', { name: 'Root cause' })).toBeInTheDocument();
    expect(screen.getByText(/ev-8 \(query_metrics\)/)).toBeInTheDocument();
  });

  it('reports a broken chain', async () => {
    server.use(
      http.get(`/api/incidents/${ID}/audit`, () =>
        HttpResponse.json({
          ...auditApproved,
          chain_ok: false,
          chain_message: 'entry 7: hash mismatch',
        }),
      ),
    );
    const { user } = renderApp(`/incident/${ID}`);
    await user.click(await screen.findByRole('tab', { name: 'Audit log' }));
    expect(await screen.findByText('Hash chain broken.')).toBeInTheDocument();
    expect(screen.getByText(/entry 7: hash mismatch/)).toBeInTheDocument();
  });

  it('flags evidence that carried an injection attempt', async () => {
    const { user } = renderApp('/incident/inc-9dafc51474a1');
    await user.click(await screen.findByRole('tab', { name: /Evidence/ }));
    expect(screen.getAllByText('injection flagged').length).toBeGreaterThan(0);
  });

  it('shows a not found error', async () => {
    renderApp('/incident/inc-missing');
    expect(await screen.findByRole('alert')).toHaveTextContent('incident not found');
  });
});
