// Tests for the HTTP client: the /api prefix, ApiError messages, unreachable
// API and query strings.
//
// Author: Animesh Kumar Dubey

import { describe, expect, it, vi } from 'vitest';
import { mockApi } from '../test/utils';
import { ApiError, getJson, query, request } from './http';

describe('http client', () => {
  it('prefixes /api and returns the parsed body', async () => {
    const { calls } = mockApi({ 'GET /api/health': { status: 'ok' } });
    await expect(getJson('/health')).resolves.toEqual({ status: 'ok' });
    expect(calls[0]).toMatchObject({
      method: 'GET',
      path: '/api/health',
      headers: { accept: 'application/json' },
    });
  });

  it("throws an ApiError with the server's error text on a non-2xx status", async () => {
    mockApi({ 'GET /api/orders/x': { status: 404, body: { error: 'order not found' } } });
    const err = await getJson('/orders/x').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 404, message: 'order not found' });
  });

  it('reports an unreachable API as status 0, and a gateway error as not reachable', async () => {
    vi.stubGlobal(
      'fetch',
      vi.fn(() => Promise.reject(new TypeError('Failed to fetch'))),
    );
    await expect(getJson('/health')).rejects.toMatchObject({
      status: 0,
      message: 'The API is not reachable',
    });
    mockApi({ 'GET /api/health': { status: 502, body: '' } });
    await expect(getJson('/health')).rejects.toMatchObject({
      status: 502,
      message: 'The API is not reachable',
    });
  });

  it('request() never throws on an HTTP status and exposes the headers', async () => {
    mockApi({
      'POST /api/orders': {
        status: 409,
        body: { error: 'conflict' },
        headers: { 'idempotent-replayed': 'false' },
      },
    });
    const res = await request('/orders', { method: 'POST', body: '{}' });
    expect(res.status).toBe(409);
    expect(res.headers.get('idempotent-replayed')).toBe('false');
  });

  it('query() drops empty values', () => {
    expect(query({ status: 'open', limit: 5, outcome: undefined, q: '' })).toBe(
      '?status=open&limit=5',
    );
    expect(query({})).toBe('');
  });
});
