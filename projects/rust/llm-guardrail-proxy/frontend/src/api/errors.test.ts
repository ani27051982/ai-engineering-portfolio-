// Tests for the error handling of the API client: the FastAPI and plain message
// body shapes, non-JSON gateway errors, JSON bodies and the readiness probe.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { server } from '../test/server';
import { ApiError, describeError, errorMessage, sendJSON, toApiError } from './client';
import { guardApi } from './guard';

describe('errorMessage', () => {
  it('reads FastAPI detail strings and validation lists', () => {
    expect(errorMessage({ detail: 'not found' })).toBe('not found');
    expect(
      errorMessage({
        detail: [
          { msg: 'field required', loc: ['body', 'tenant'] },
          { msg: 'too long', loc: 'body' },
          { loc: ['body', 'x'] },
          null,
        ],
      }),
    ).toBe('tenant: field required; too long');
  });

  it('falls back to a message field and ignores bodies it does not know', () => {
    expect(errorMessage({ message: 'plain message' })).toBe('plain message');
    expect(errorMessage({ detail: [{ nothing: true }] })).toBeUndefined();
    expect(errorMessage({ error: { code: 'x' } })).toBeUndefined();
    expect(errorMessage('text')).toBeUndefined();
    expect(errorMessage(null)).toBeUndefined();
  });
});

describe('toApiError', () => {
  it('keeps the request id from the body over the header', async () => {
    const res = new Response(JSON.stringify({ error: 'bad', request_id: 'body-id' }), {
      status: 400,
      statusText: 'Bad Request',
      headers: { 'X-Request-ID': 'header-id' },
    });
    const err = await toApiError(res);
    expect(err).toMatchObject({ status: 400, message: 'bad', requestId: 'body-id' });
    expect(err.retryAfter).toBeUndefined();
  });

  it('says the API is not reachable for a gateway error page', async () => {
    const res = new Response('<html>bad gateway</html>', {
      status: 502,
      statusText: 'Bad Gateway',
      headers: { 'X-Request-ID': 'gw-1' },
    });
    const err = await toApiError(res);
    expect(err.message).toBe('The API is not reachable.');
    expect(err.requestId).toBe('gw-1');
  });

  it('keeps the message the API gave on a 503', async () => {
    const res = new Response(JSON.stringify({ error: 'draining' }), { status: 503 });
    expect((await toApiError(res)).message).toBe('draining');
  });
});

describe('request', () => {
  it('sends JSON bodies with a content type, and none without a body', async () => {
    const seen: { type: string | null; body: string }[] = [];
    server.use(
      http.post('/api/admin/policies/reload', async ({ request }) => {
        seen.push({ type: request.headers.get('Content-Type'), body: await request.text() });
        return HttpResponse.json({ version: 'v2', changed: true });
      }),
    );
    await expect(sendJSON('POST', '/admin/policies/reload', { a: 1 })).resolves.toEqual({
      version: 'v2',
      changed: true,
    });
    await sendJSON('POST', '/admin/policies/reload');
    expect(seen[0]).toEqual({ type: 'application/json', body: '{"a":1}' });
    expect(seen[1]?.type).toBeNull();
    expect(seen[1]?.body).toBe('');
  });
});

describe('describeError', () => {
  it('describes API errors, plain errors and anything else', () => {
    expect(describeError(new ApiError(403, 'forbidden'))).toBe(
      'forbidden. Set the admin key in Settings.',
    );
    expect(describeError(new ApiError(429, 'slow down'))).toBe('slow down');
    expect(describeError(new ApiError(500, 'boom'))).toBe('boom');
    expect(describeError(new Error('plain'))).toBe('plain');
    expect(describeError('just text')).toBe('just text');
  });
});

describe('readiness', () => {
  it('reports an unreachable API and a body that is not JSON', async () => {
    server.use(http.get('/api/readyz', () => HttpResponse.error()));
    await expect(guardApi.readiness()).rejects.toThrow('The API is not reachable');
    server.use(http.get('/api/readyz', () => new HttpResponse('down', { status: 503 })));
    await expect(guardApi.readiness()).rejects.toThrow('readiness check failed with HTTP 503');
  });
});
