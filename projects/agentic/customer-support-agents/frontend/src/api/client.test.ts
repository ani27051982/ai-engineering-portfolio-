// Tests for the API client: console key header, error mapping, offline messages
// and approval posts.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { setConsoleKey } from '../lib/consoleKey';
import { KEY, server } from '../test/server';
import { ApiError, OFFLINE_MESSAGE, api } from './client';

describe('api client', () => {
  it('sends the console key from session storage to console endpoints only', async () => {
    const seen: (string | null)[] = [];
    server.use(
      http.get('/api/stats', ({ request }) => {
        seen.push(request.headers.get('x-console-key'));
        return HttpResponse.json({
          conversations: {},
          messages: 0,
          actions: {},
          approvals: {},
          handoffs: 0,
          avgTurnsResolved: null,
        });
      }),
      http.get('/api/meta', ({ request }) => {
        seen.push(request.headers.get('x-console-key'));
        return HttpResponse.json({});
      }),
    );
    setConsoleKey(KEY);
    await api.stats();
    await api.meta();
    expect(seen).toEqual([KEY, null]);
  });

  it('turns an error body into an ApiError and flags a refused key', async () => {
    setConsoleKey('wrong');
    const err = await api.stats().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect(err).toMatchObject({
      status: 401,
      message: 'missing or wrong X-Console-Key',
      needsConsoleKey: true,
    });
  });

  it('reports an unreachable API and a gateway error in plain words', async () => {
    server.use(http.get('/api/meta', () => HttpResponse.error()));
    await expect(api.meta()).rejects.toMatchObject({ status: 0, message: OFFLINE_MESSAGE });
    server.use(http.get('/api/meta', () => new HttpResponse('Bad Gateway', { status: 502 })));
    await expect(api.meta()).rejects.toMatchObject({ status: 502, message: OFFLINE_MESSAGE });
  });

  it('returns null when no evaluation has been saved', async () => {
    setConsoleKey(KEY);
    server.use(
      http.get('/api/eval/runs/latest', () =>
        HttpResponse.json({ error: 'no evaluation run yet' }, { status: 404 }),
      ),
    );
    expect(await api.latestEval()).toBeNull();
  });

  it('posts an approval decision with the note', async () => {
    setConsoleKey(KEY);
    let body: unknown;
    server.use(
      http.post('/api/approvals/:id', async ({ request, params }) => {
        body = { id: params.id, ...((await request.json()) as object) };
        return HttpResponse.json({ approval: {} });
      }),
    );
    await api.decideApproval('apr_1', 'reject', 'send photos');
    expect(body).toEqual({ id: 'apr_1', decision: 'reject', note: 'send photos' });
  });
});
