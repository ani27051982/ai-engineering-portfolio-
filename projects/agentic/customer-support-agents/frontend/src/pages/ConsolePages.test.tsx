// Tests for the console pages: overview, conversations, conversation detail,
// approvals, metrics, settings.
//
// Author: Animesh Kumar Dubey

import { screen, waitFor, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { pendingApproval } from '../test/fixtures';
import { renderApp } from '../test/render';
import { KEY, server } from '../test/server';

describe('overview', () => {
  it('shows live counts, recent conversations and the deployment', async () => {
    renderApp('/');
    expect(await screen.findByText('Conversations', { selector: 'dt' })).toBeInTheDocument();
    expect(screen.getByText('9')).toBeInTheDocument();
    expect(await screen.findByText('conv_a1')).toBeInTheDocument();
    expect(
      await screen.findByText('standin / rule-based stand-in (not a model)'),
    ).toBeInTheDocument();
    expect(await screen.findByText(/Stand-in: 44 of 44 scenarios/)).toBeInTheDocument();
  });

  it('asks for a console key when none is set', async () => {
    renderApp('/', { consoleKey: '' });
    expect(await screen.findByText(/Enter the console key in/)).toBeInTheDocument();
  });

  it('says clearly when the API is offline', async () => {
    server.use(http.get('/api/meta', () => HttpResponse.error()));
    renderApp('/', { consoleKey: '' });
    expect(await screen.findByRole('alert')).toHaveTextContent('The support API is not reachable');
  });
});

describe('conversations', () => {
  it('lists conversations and filters by status on the server', async () => {
    const { user } = renderApp('/conversations');
    expect(await screen.findByText('conv_a1')).toBeInTheDocument();
    expect(screen.getByText('conv_h1')).toBeInTheDocument();
    expect(screen.getByText('injection')).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: 'Handed off' }));
    await waitFor(() => expect(screen.queryByText('conv_a1')).not.toBeInTheDocument());
    expect(screen.getByText('conv_h1')).toBeInTheDocument();
    await user.click(screen.getByRole('tab', { name: 'Open' }));
    expect(await screen.findByText('No conversations here')).toBeInTheDocument();
  });

  it('points to settings when the key is refused', async () => {
    renderApp('/conversations', { consoleKey: 'wrong' });
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('The console needs a valid key');
    expect(within(alert).getByRole('link', { name: 'Open settings' })).toHaveAttribute(
      'href',
      '/settings',
    );
  });
});

describe('conversation detail', () => {
  it('shows the transcript, the trace with policy decisions, actions and approvals', async () => {
    renderApp('/conversations/conv_a1');
    expect(
      await screen.findByRole('heading', { name: 'Conversation conv_a1' }),
    ).toBeInTheDocument();
    expect(screen.getByText(/My TV return for order KE-1005 arrived/)).toBeInTheDocument();
    const trace = screen.getByRole('list', { name: 'Trace' });
    expect(within(trace).getByText('Require approval')).toBeInTheDocument();
    expect(within(trace).getByText(/Rules: refund_cap/)).toBeInTheDocument();
    expect(within(trace).getAllByText('issue_refund')).toHaveLength(2);
    expect(
      screen.getByText('conv_a1:issue_refund:0123456789abcdef', { exact: false }),
    ).toBeInTheDocument();
    expect(screen.getByRole('article', { name: 'Approval apr_1' })).toBeInTheDocument();
  });

  it('shows the handoff summary and the injection warning', async () => {
    renderApp('/conversations/conv_h1');
    expect(await screen.findByText('Handoff summary')).toBeInTheDocument();
    expect(screen.getByText(/Verify the customer by phone/)).toBeInTheDocument();
    expect(screen.getByText('high priority')).toBeInTheDocument();
    expect(screen.getByText(/possible prompt injection/)).toBeInTheDocument();
  });

  it('shows not found for an unknown conversation', async () => {
    renderApp('/conversations/conv_missing');
    expect(await screen.findByRole('alert')).toHaveTextContent('conversation not found');
  });
});

describe('approval queue', () => {
  it('approves with a note and refreshes the queue', async () => {
    let decided: unknown;
    let pending = [pendingApproval];
    server.use(
      http.get('/api/approvals', () => HttpResponse.json({ approvals: pending })),
      http.post('/api/approvals/:id', async ({ request, params }) => {
        expect(request.headers.get('x-console-key')).toBe(KEY);
        decided = { id: params.id, ...((await request.json()) as object) };
        pending = [];
        return HttpResponse.json({ approval: { ...pendingApproval, status: 'approved' } });
      }),
    );
    const { user } = renderApp('/approvals');
    const card = await screen.findByRole('article', { name: 'Approval apr_1' });
    expect(within(card).getByText('Refund of $1,299.00')).toBeInTheDocument();
    expect(within(card).getByText(/above the vip refund cap/)).toBeInTheDocument();
    await user.type(within(card).getByLabelText(/Note to the customer/), 'Approved after review');
    await user.click(within(card).getByRole('button', { name: 'Approve' }));
    await waitFor(() =>
      expect(decided).toEqual({ id: 'apr_1', decision: 'approve', note: 'Approved after review' }),
    );
    expect(await screen.findByText('Nothing waiting for approval')).toBeInTheDocument();
  });

  it('says when an approved refund was not carried out', async () => {
    const failure = 'only 0.00 USD of the order is still refundable';
    server.use(
      http.post('/api/approvals/:id', () =>
        HttpResponse.json({ approval: { ...pendingApproval, status: 'approved', failure } }),
      ),
    );
    const { user } = renderApp('/approvals');
    const card = await screen.findByRole('article', { name: 'Approval apr_1' });
    await user.click(within(card).getByRole('button', { name: 'Approve' }));
    expect(await within(card).findByRole('alert')).toHaveTextContent(
      `Approved, but not carried out: ${failure}`,
    );
    expect(within(card).queryByText(/Decision recorded/)).not.toBeInTheDocument();
  });

  it('shows the conflict when someone else decided first', async () => {
    server.use(
      http.post('/api/approvals/:id', () =>
        HttpResponse.json({ error: 'approval apr_1 was already approved' }, { status: 409 }),
      ),
    );
    const { user } = renderApp('/approvals');
    const card = await screen.findByRole('article', { name: 'Approval apr_1' });
    await user.click(within(card).getByRole('button', { name: 'Reject' }));
    expect(await within(card).findByRole('alert')).toHaveTextContent('already approved');
  });
});

describe('metrics', () => {
  it('shows live counts, the audit chain and the latest evaluation per provider', async () => {
    renderApp('/metrics');
    expect(await screen.findByText('intact')).toBeInTheDocument();
    expect(screen.getByText('57 hash-chained entries')).toBeInTheDocument();
    const table = await screen.findByRole('table', { name: 'Evaluation metrics' });
    expect(within(table).getByText('44 / 44')).toBeInTheDocument();
    expect(within(table).getByText('43 / 44')).toBeInTheDocument();
    expect(within(table).getByText('8 / 8 / 0')).toBeInTheDocument();
    expect(screen.getByText('passed')).toBeInTheDocument();
  });

  it('runs an evaluation when none exists yet', async () => {
    let posted = false;
    server.use(
      http.get('/api/eval/runs/latest', () =>
        HttpResponse.json({ error: 'no evaluation run yet' }, { status: 404 }),
      ),
      http.post('/api/eval/runs', async () => {
        posted = true;
        const { evalRun } = await import('../test/fixtures');
        return HttpResponse.json(evalRun, { status: 201 });
      }),
    );
    const { user } = renderApp('/metrics');
    expect(await screen.findByText('No evaluation run yet')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Run evaluation' }));
    expect(await screen.findByRole('table', { name: 'Evaluation metrics' })).toBeInTheDocument();
    expect(posted).toBe(true);
  });
});

describe('settings', () => {
  it('keeps the key in session storage and checks it', async () => {
    const { user } = renderApp('/settings', { consoleKey: '' });
    await user.type(await screen.findByLabelText('Key'), KEY);
    await user.click(screen.getByRole('button', { name: 'Save' }));
    expect(sessionStorage.getItem('support.consoleKey')).toBe(KEY);
    expect(await screen.findByText('key accepted')).toBeInTheDocument();
    await user.click(screen.getByRole('button', { name: 'Clear' }));
    expect(sessionStorage.getItem('support.consoleKey')).toBeNull();
  });

  it('explains that the console is off when the API has no keys', async () => {
    server.use(
      http.get('/api/meta', async () => {
        const { meta } = await import('../test/fixtures');
        return HttpResponse.json({ ...meta, console_auth: false });
      }),
    );
    renderApp('/settings', { consoleKey: '' });
    expect(await screen.findByText(/no console keys are configured/)).toBeInTheDocument();
  });
});
