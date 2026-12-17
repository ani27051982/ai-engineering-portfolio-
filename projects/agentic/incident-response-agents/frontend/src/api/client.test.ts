// Tests for the API client: API key header, error bodies, Retry-After, proxy
// errors and network failures.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { setApiKey } from '../lib/apiKey';
import { server } from '../test/server';
import { ApiError, describeError, errorMessage, getJSON, sendJSON } from './client';

describe('API client', () => {
  it('sends the API key from session storage and parses JSON', async () => {
    let seen: string | null = null;
    server.use(
      http.get('/api/v1/thing', ({ request }) => {
        seen = request.headers.get('X-API-Key');
        return HttpResponse.json({ ok: true });
      }),
    );
    setApiKey('  k-123  ');
    await expect(getJSON('/v1/thing')).resolves.toEqual({ ok: true });
    expect(seen).toBe('k-123');
  });

  it('omits the header when no key is set', async () => {
    let had = true;
    server.use(
      http.get('/api/v1/thing', ({ request }) => {
        had = request.headers.has('X-API-Key');
        return HttpResponse.json({});
      }),
    );
    await getJSON('/v1/thing');
    expect(had).toBe(false);
  });

  it('turns error bodies into ApiError with the request id and Retry-After', async () => {
    server.use(
      http.post('/api/v1/thing', () =>
        HttpResponse.json(
          { error: 'rate limit exceeded for this tenant', request_id: 'abc' },
          { status: 429, headers: { 'Retry-After': '3' } },
        ),
      ),
    );
    const err = await sendJSON('POST', '/v1/thing', {}).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    const api = err as ApiError;
    expect([api.status, api.message, api.requestId, api.retryAfter]).toEqual([
      429,
      'rate limit exceeded for this tenant',
      'abc',
      3,
    ]);
    expect(describeError(api)).toBe('rate limit exceeded for this tenant; retry in 3 s.');
  });

  it('reports a proxy error without a JSON body as the API being unreachable', async () => {
    server.use(
      http.get(
        '/api/v1/thing',
        () => new HttpResponse('<html>bad gateway</html>', { status: 502 }),
      ),
    );
    await expect(getJSON('/v1/thing')).rejects.toMatchObject({
      status: 502,
      message: 'The API is not reachable.',
    });
  });

  it('reports a network failure as status 0', async () => {
    server.use(http.get('/api/v1/thing', () => HttpResponse.error()));
    await expect(getJSON('/v1/thing')).rejects.toMatchObject({ status: 0 });
  });

  it('points at Settings for a 401', () => {
    expect(describeError(new ApiError(401, 'invalid API key'))).toMatch(/Settings/);
  });
});

describe('errorMessage', () => {
  it('reads the error shapes of the backends', () => {
    expect(errorMessage({ error: 'invalid API key' })).toBe('invalid API key');
    expect(
      errorMessage({ error: { code: 'not_found', message: 'collection "x" not found' } }),
    ).toBe('collection "x" not found');
    expect(errorMessage({ detail: 'incident not found' })).toBe('incident not found');
    expect(
      errorMessage({
        detail: [{ loc: ['body', 'reason'], msg: 'String should have at least 3 characters' }],
      }),
    ).toBe('reason: String should have at least 3 characters');
    expect(errorMessage('plain')).toBeUndefined();
    expect(errorMessage({ other: 1 })).toBeUndefined();
  });
});
