/**
 * Unit tests for the API client: request shapes, the service's error body and offline errors.
 *
 * @author Animesh Kumar Dubey
 */
import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { server } from '../test/server';
import { ApiError, ask, getChunk, lastEval, search } from './client';

describe('client', () => {
  it('sends the question with a null as-of date when none is given', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/v1/ask', async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json({ refused: false });
      }),
    );
    await ask('How long?', '');
    expect(sent).toEqual({ question: 'How long?', as_of: null });
  });

  it('turns the JSON error body into an ApiError with code and message', async () => {
    server.use(
      http.post('/api/v1/search', () =>
        HttpResponse.json(
          { error: 'invalid_request', message: 'k must be less than or equal to 50' },
          { status: 400 },
        ),
      ),
    );
    const err = await search('x', 'hybrid', 99, '').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(400);
    expect((err as ApiError).code).toBe('invalid_request');
    expect((err as ApiError).message).toBe('k must be less than or equal to 50');
  });

  it('reports a proxy without upstream as offline', async () => {
    server.use(
      http.get('/api/v1/chunks/:id', () => new HttpResponse('bad gateway', { status: 502 })),
    );
    const err = (await getChunk('a').catch((e: unknown) => e)) as ApiError;
    expect(err.offline).toBe(true);
    expect(err.message).toContain('not answering');
  });

  it('treats a missing eval report as null', async () => {
    expect(await lastEval()).toBeNull();
  });
});
