// Tests for the HTTP client: path prefix, ApiError on failures, unreachable API
// and query strings.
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
    mockApi({
      'GET /api/admin/clients': {
        status: 401,
        body: { error: 'unauthorized', message: 'Send Authorization: Bearer <admin key>' },
      },
    });
    const err = await getJson('/admin/clients').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({ status: 401, message: 'Send Authorization: Bearer <admin key>' });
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
      'POST /api/mcp': {
        status: 401,
        body: { error: 'unauthorized' },
        headers: { 'www-authenticate': 'Bearer realm="mcp"' },
      },
    });
    const res = await request('/mcp', { method: 'POST', body: '{}' });
    expect(res.status).toBe(401);
    expect(res.headers.get('www-authenticate')).toBe('Bearer realm="mcp"');
  });

  it('query() drops empty values', () => {
    expect(query({ limit: 5, client: undefined, tool: '' })).toBe('?limit=5');
    expect(query({})).toBe('');
  });
});
