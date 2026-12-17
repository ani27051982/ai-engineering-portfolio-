// Tests for the API client: bearer admin key, error body shapes, 401, 429 and
// network errors.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { setAdminKey } from '../lib/adminKey';
import { server } from '../test/server';
import { ApiError, describeError, errorMessage, getJSON } from './client';
import { queryString } from './guard';

describe('client', () => {
  it('sends the admin key as a bearer token', async () => {
    let seen: string | null = null;
    server.use(
      http.get('/api/admin/info', ({ request }) => {
        seen = request.headers.get('Authorization');
        return HttpResponse.json({ ok: true });
      }),
    );
    setAdminKey('  some-admin-key-123  ');
    await getJSON('/admin/info');
    expect(seen).toBe('Bearer some-admin-key-123');
  });

  it('sends no header without a key', async () => {
    let has = true;
    server.use(
      http.get('/api/admin/info', ({ request }) => {
        has = request.headers.has('Authorization');
        return HttpResponse.json({});
      }),
    );
    setAdminKey('');
    await getJSON('/admin/info');
    expect(has).toBe(false);
  });

  it('reads both error shapes the proxy uses', () => {
    expect(errorMessage({ error: 'admin key required' })).toBe('admin key required');
    expect(errorMessage({ error: { code: 'x', message: 'from the proxy route' } })).toBe(
      'from the proxy route',
    );
  });

  it('turns 401, 429 and network failures into readable errors', async () => {
    server.use(
      http.get('/api/admin/budgets', () =>
        HttpResponse.json({ error: 'slow down' }, { status: 429, headers: { 'Retry-After': '3' } }),
      ),
    );
    const err = await getJSON('/admin/budgets').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(describeError(err)).toBe('slow down; retry in 3 s.');
    expect(describeError(new ApiError(401, 'admin key required'))).toBe(
      'admin key required. Set the admin key in Settings.',
    );
    server.use(http.get('/api/admin/info', () => HttpResponse.error()));
    await expect(getJSON('/admin/info')).rejects.toThrow('The API is not reachable');
  });

  it('builds query strings from set values only', () => {
    expect(queryString({ hours: 24, tenant: undefined, policy: '' })).toBe('?hours=24');
    expect(queryString({})).toBe('');
  });
});
