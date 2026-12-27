// Tests for the API client: problem+json errors, an unreachable API, the replay header and the
// Idempotency-Key on every POST.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { problem, server } from '../test/server';
import {
  ApiError,
  capturePayment,
  createPayment,
  getPayment,
  newIdempotencyKey,
  reconcile,
} from './client';

describe('api client', () => {
  it('turns a problem+json body into an ApiError with its code', async () => {
    server.use(
      http.post('/api/v1/payments/:id/capture', () =>
        problem(409, 'illegal_transition', 'cannot move VOIDED to CAPTURED', {
          from_state: 'VOIDED',
          to_state: 'CAPTURED',
        }),
      ),
    );
    const err = await capturePayment('pay_1', null, 'k1').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    const apiError = err as ApiError;
    expect(apiError.status).toBe(409);
    expect(apiError.code).toBe('illegal_transition');
    expect(apiError.message).toBe('cannot move VOIDED to CAPTURED');
    expect(apiError.problem?.from_state).toBe('VOIDED');
    expect(apiError.offline).toBe(false);
  });

  it('reports an unreachable API as offline', async () => {
    server.use(http.get('/api/v1/payments/:id', () => HttpResponse.error()));
    const err = (await getPayment('pay_1').catch((e: unknown) => e)) as ApiError;
    expect(err.status).toBe(0);
    expect(err.offline).toBe(true);
  });

  it('sends the Idempotency-Key and reads Idempotent-Replayed', async () => {
    const seen: (string | null)[] = [];
    server.use(
      http.post('/api/v1/payments', ({ request }) => {
        seen.push(request.headers.get('Idempotency-Key'));
        return HttpResponse.json(
          { id: 'pay_1' },
          { status: 201, headers: { 'Idempotent-Replayed': 'true' } },
        );
      }),
    );
    const result = await createPayment(
      { merchant_id: 'juniper-tea', amount: 100, currency: 'GBP' },
      'key-1',
    );
    expect(seen).toEqual(['key-1']);
    expect(result).toMatchObject({ status: 201, replayed: true, idempotencyKey: 'key-1' });
  });

  it('posts a settlement file as text/csv with its name', async () => {
    let contentType: string | null = null;
    let name: string | null = null;
    let body = '';
    server.use(
      http.post('/api/v1/reconciliations', async ({ request }) => {
        contentType = request.headers.get('Content-Type');
        name = request.headers.get('X-File-Name');
        body = await request.text();
        return HttpResponse.json({ id: 'rec_1' }, { status: 200 });
      }),
    );
    const result = await reconcile('a,b\n1,2\n', 'day.csv', 'key-2');
    expect(contentType).toBe('text/csv');
    expect(name).toBe('day.csv');
    expect(body).toBe('a,b\n1,2\n');
    expect(result.status).toBe(200);
    expect(result.replayed).toBe(false);
  });

  it('sends a file name that is not Latin-1', async () => {
    const names: string[] = [];
    server.use(
      http.post('/api/v1/reconciliations', ({ request }) => {
        names.push(request.headers.get('X-File-Name') ?? '');
        return HttpResponse.json({ id: 'rec_1' }, { status: 201 });
      }),
    );
    await reconcile('a,b\n', '\u7d50\u7b97 2026\u201312.csv', 'key-3');
    expect(decodeURIComponent(names[0] ?? '')).toBe('\u7d50\u7b97 2026\u201312.csv');
  });

  it('makes distinct keys with a prefix', () => {
    const a = newIdempotencyKey('ui-pay');
    expect(a).toMatch(/^ui-pay-[0-9a-f-]{36}$/);
    expect(newIdempotencyKey('ui-pay')).not.toBe(a);
  });
});
