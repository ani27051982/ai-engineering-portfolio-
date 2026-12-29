// Mock Service Worker handlers that answer like the Spring Boot service, from the recorded
// fixtures. Mutating calls check the Idempotency-Key header like the real API does.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import type { Payment, Problem } from '../api/types';
import {
  authorized,
  balances,
  merchants,
  payments,
  postings,
  report,
  runs,
  settled,
  transactions,
  stats,
  trialBalance,
} from './fixtures';
import { LOCAL_USER } from '../lib/session';

export function problem(status: number, code: string, detail: string, extra: Problem = {}) {
  return HttpResponse.json(
    { type: `urn:payments-ledger:problem:${code}`, title: code, status, detail, code, ...extra },
    { status, headers: { 'Content-Type': 'application/problem+json' } },
  );
}

function keyed(request: Request): ReturnType<typeof problem> | null {
  return request.headers.get('Idempotency-Key')
    ? null
    : problem(400, 'missing_idempotency_key', 'Idempotency-Key header is required');
}

const byId: Record<string, Payment> = { [authorized.id]: authorized, [settled.id]: settled };

export const handlers = [
  http.get('/api/v1/me', () => HttpResponse.json(LOCAL_USER)),
  http.get('/api/v1/stats', () => HttpResponse.json(stats)),
  http.get('/api/v1/merchants', () =>
    HttpResponse.json({ items: merchants, count: merchants.length }),
  ),
  http.get('/api/v1/payments', ({ request }) => {
    const state = new URL(request.url).searchParams.get('state');
    const items = state ? payments.filter((p) => p.state === state) : payments;
    return HttpResponse.json({ items, count: items.length });
  }),
  http.get('/api/v1/payments/:id', ({ params }) => {
    const p = byId[String(params.id)];
    return p
      ? HttpResponse.json(p)
      : problem(404, 'not_found', `payment ${String(params.id)} does not exist`);
  }),
  http.post('/api/v1/payments', async ({ request }) => {
    const missing = keyed(request);
    if (missing) return missing;
    const body = (await request.json()) as { amount: number };
    return HttpResponse.json(
      { ...authorized, amount: body.amount, authorized_amount: body.amount },
      { status: 201 },
    );
  }),
  http.post('/api/v1/payments/:id/capture', ({ request }) => {
    const missing = keyed(request);
    if (missing) return missing;
    return HttpResponse.json({ ...authorized, state: 'CAPTURED', allowed_transitions: [] });
  }),
  http.post('/api/v1/payments/:id/void', ({ request }) => {
    const missing = keyed(request);
    if (missing) return missing;
    return HttpResponse.json({ ...authorized, state: 'VOIDED', allowed_transitions: [] });
  }),
  http.post('/api/v1/payments/:id/refunds', ({ request }) => {
    const missing = keyed(request);
    if (missing) return missing;
    return HttpResponse.json({ ...settled, state: 'PARTIALLY_REFUNDED' }, { status: 201 });
  }),
  http.get('/api/v1/ledger/transactions/:id', ({ params }) => {
    const tx = transactions.find((t) => t.id === params.id);
    return tx ? HttpResponse.json(tx) : problem(404, 'not_found', 'no such transaction');
  }),
  http.get('/api/v1/ledger/trial-balance', () => HttpResponse.json(trialBalance)),
  http.get('/api/v1/accounts/balances', () =>
    HttpResponse.json({ items: balances, count: balances.length }),
  ),
  http.get('/api/v1/accounts/:id/postings', () => HttpResponse.json(postings)),
  http.get('/api/v1/reconciliations', () => HttpResponse.json({ items: runs, count: runs.length })),
  http.get('/api/v1/reconciliations/:id', ({ params }) =>
    params.id === report.id
      ? HttpResponse.json(report)
      : problem(404, 'not_found', `reconciliation ${String(params.id)} does not exist`),
  ),
  http.post('/api/v1/reconciliations', ({ request }) => {
    const missing = keyed(request);
    if (missing) return missing;
    return HttpResponse.json(report, { status: 201 });
  }),
];

export const server = setupServer(...handlers);
