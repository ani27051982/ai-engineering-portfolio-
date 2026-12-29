// Tests for the reconciliation page: running a pasted settlement file, the report with every
// outcome, filtering rows, a re-run that returns the stored report, and a bad file.
//
// Author: Animesh Kumar Dubey

import { screen, within } from '@testing-library/react';
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { balances, report } from '../test/fixtures';
import { renderApp } from '../test/render';
import { problem, server } from '../test/server';

const CSV =
  'processor_ref,payment_id,amount,currency,status,settled_at\n' +
  'psp_1c6c5fcf0dc15bc7,pay_4c4587c8cbf90bac386862b9,694,EUR,SETTLED,2026-12-17T06:00:00Z\n';

describe('Reconciliation page', () => {
  it('runs a pasted file and shows the report', async () => {
    let body = '';
    let key: string | null = null;
    server.use(
      http.post('/api/v1/reconciliations', async ({ request }) => {
        body = await request.text();
        key = request.headers.get('Idempotency-Key');
        return HttpResponse.json(report, { status: 201 });
      }),
    );
    const { user } = renderApp('/reconciliation');
    await user.click(await screen.findByPlaceholderText(/^processor_ref,/));
    await user.paste(CSV);
    await user.click(screen.getByRole('button', { name: 'Reconcile' }));
    expect(await screen.findByText(/Reconciliation: HTTP 201/)).toBeInTheDocument();
    expect(body).toBe(CSV);
    expect(key).toMatch(/^ui-rec-/);
    const summary = await screen.findByLabelText('Summary');
    expect(within(summary).getByRole('button', { name: /15\s*matched/ })).toBeInTheDocument();
    expect(
      within(summary).getByRole('button', { name: /2\s*missing in file/ }),
    ).toBeInTheDocument();
    expect(screen.getAllByText('amount mismatch').length).toBeGreaterThan(1);
  });

  it('sends an unedited file byte for byte', async () => {
    let bytes = new Uint8Array();
    server.use(
      http.post('/api/v1/reconciliations', async ({ request }) => {
        bytes = new Uint8Array(await request.arrayBuffer());
        return HttpResponse.json(report, { status: 201 });
      }),
    );
    const { user } = renderApp('/reconciliation');
    const original = new TextEncoder().encode(`\uFEFF${CSV}`);
    await user.upload(
      await screen.findByLabelText('Load CSV file'),
      new File([original], 'day.csv'),
    );
    await expect.poll(() => screen.getByPlaceholderText(/^processor_ref,/)).toHaveValue(CSV);
    await user.click(screen.getByRole('button', { name: 'Reconcile' }));
    expect(await screen.findByText(/Reconciliation: HTTP 201/)).toBeInTheDocument();
    expect(Array.from(bytes)).toEqual(Array.from(original));
  });

  it('refreshes the account balances a run has changed', async () => {
    let loads = 0;
    server.use(
      http.get('/api/v1/accounts/balances', () => {
        loads += 1;
        return HttpResponse.json({ items: balances, count: balances.length });
      }),
    );
    const { user } = renderApp('/ledger');
    await screen.findByRole('button', { name: 'cash:clearing USD' });
    await user.click(screen.getByRole('link', { name: 'Reconciliation' }));
    await user.click(await screen.findByPlaceholderText(/^processor_ref,/));
    await user.paste(CSV);
    await user.click(screen.getByRole('button', { name: 'Reconcile' }));
    expect(await screen.findByText(/Reconciliation: HTTP 201/)).toBeInTheDocument();
    await user.click(screen.getByRole('link', { name: 'Ledger' }));
    await expect.poll(() => loads).toBe(2);
  });

  it('filters the rows by outcome', async () => {
    const { user } = renderApp(`/reconciliation/${report.id}`);
    const summary = await screen.findByLabelText('Summary');
    const rowsBefore = screen.getAllByRole('row').length;
    await user.click(within(summary).getByRole('button', { name: /currency mismatch/ }));
    expect(screen.getAllByRole('row')).toHaveLength(2);
    expect(rowsBefore).toBe(report.rows.length + 1);
  });

  it('says when the same file returned the stored report', async () => {
    server.use(
      http.post('/api/v1/reconciliations', () =>
        HttpResponse.json(report, { status: 200, headers: { 'Idempotent-Replayed': 'true' } }),
      ),
    );
    const { user } = renderApp('/reconciliation');
    await user.click(await screen.findByPlaceholderText(/^processor_ref,/));
    await user.paste(CSV);
    await user.click(screen.getByRole('button', { name: 'Reconcile' }));
    expect(
      await screen.findByText(/HTTP 200, replayed from the idempotency store/),
    ).toBeInTheDocument();
  });

  it('shows a bad file as a problem', async () => {
    server.use(
      http.post('/api/v1/reconciliations', () =>
        problem(400, 'invalid_settlement_file', 'line 2: amount must be a positive integer'),
      ),
    );
    const { user } = renderApp('/reconciliation');
    await user.click(await screen.findByPlaceholderText(/^processor_ref,/));
    await user.paste('processor_ref,payment_id,amount,currency,status,settled_at\nx,y,z,USD,S,T\n');
    await user.click(screen.getByRole('button', { name: 'Reconcile' }));
    const alert = await screen.findByRole('alert');
    expect(alert).toHaveTextContent('invalid_settlement_file');
    expect(alert).toHaveTextContent('amount must be a positive integer');
  });

  it('lists earlier runs', async () => {
    renderApp('/reconciliation');
    expect(await screen.findByText(report.id)).toBeInTheDocument();
  });
});
