// Tests for the API client: error body parsing, Retry-After, API key header,
// JSON posts and network errors.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { setApiKey } from '../lib/apiKey';
import { server } from '../test/server';
import { ApiError, describeError, getJSON, postJSON, toApiError } from './client';

describe('toApiError', () => {
  it('reads the code, message and request id of the Go error body', async () => {
    const res = new Response(
      JSON.stringify({ error: 'not_found', message: 'no such entity', request_id: 'abc' }),
      { status: 404, headers: { 'Content-Type': 'application/json' } },
    );
    const err = await toApiError(res);
    expect(err.status).toBe(404);
    expect(err.code).toBe('not_found');
    expect(err.message).toBe('no such entity');
    expect(err.requestId).toBe('abc');
  });

  it('keeps Retry-After of a rate limited response', async () => {
    const res = new Response(JSON.stringify({ error: 'rate_limited', message: 'slow down' }), {
      status: 429,
      headers: { 'Retry-After': '3' },
    });
    const err = await toApiError(res);
    expect(err.retryAfter).toBe(3);
    expect(describeError(err)).toBe('slow down; retry in 3 s.');
  });

  it('says the API is unreachable for a proxy error page', async () => {
    const err = await toApiError(new Response('<html>bad gateway</html>', { status: 502 }));
    expect(err.message).toBe('The API is not reachable.');
  });
});

describe('requests', () => {
  it('sends the API key from session storage', async () => {
    let seen: string | null = null;
    server.use(
      http.get('/api/v1/echo', ({ request }) => {
        seen = request.headers.get('X-API-Key');
        return HttpResponse.json({ ok: true });
      }),
    );
    setApiKey('  k-1  ');
    await expect(getJSON('/v1/echo')).resolves.toEqual({ ok: true });
    expect(seen).toBe('k-1');
  });

  it('posts JSON', async () => {
    let body: unknown;
    server.use(
      http.post('/api/v1/echo', async ({ request }) => {
        body = await request.json();
        return HttpResponse.json({ ok: true });
      }),
    );
    await postJSON('/v1/echo', { query: 'x', k: 2 });
    expect(body).toEqual({ query: 'x', k: 2 });
  });

  it('turns a network failure into a clear message', async () => {
    server.use(http.get('/api/v1/echo', () => HttpResponse.error()));
    const err: unknown = await getJSON('/v1/echo').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(0);
    expect(describeError(err)).toMatch(/not reachable/);
  });

  it('points at Settings for a missing key', () => {
    expect(describeError(new ApiError(401, 'send an API key'))).toBe(
      'send an API key. Set an API key in Settings.',
    );
  });
});
