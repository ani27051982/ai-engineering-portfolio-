// Tests for the API client: health, documents, ask and search requests, uploads
// and error handling.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { queuedJob, uploaded, uploadedAgain } from '../test/fixtures';
import { KEY, server } from '../test/server';
import { ApiError, ask, getHealth, listDocuments, search, uploadDocument } from './client';

describe('api client', () => {
  it('reads health and documents through the /api prefix', async () => {
    expect((await getHealth()).modes).toEqual(['bm25', 'vector', 'hybrid']);
    expect(await listDocuments()).toHaveLength(5);
  });

  it('sends the question, mode and k, and returns the response headers', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/ask', async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json(uploaded, { headers: { 'X-Request-ID': 'r1', 'X-Cache': 'hit' } });
      }),
    );
    const reply = await ask({ question: 'q?', mode: 'bm25', k: 3 });
    expect(sent).toEqual({ question: 'q?', mode: 'bm25', k: 3 });
    expect(reply.requestId).toBe('r1');
    expect(reply.cache).toBe('hit');
  });

  it('omits an unset mode so the server default applies', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/ask', async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json(uploaded);
      }),
    );
    await ask({ question: 'q?' });
    expect(sent).toEqual({ question: 'q?' });
  });

  it('posts search parameters', async () => {
    let sent: unknown;
    server.use(
      http.post('/api/search', async ({ request }) => {
        sent = await request.json();
        return HttpResponse.json({ query: 'x', mode: 'vector', results: [] });
      }),
    );
    await search('x', 'vector', 7);
    expect(sent).toEqual({ query: 'x', mode: 'vector', k: 7 });
  });

  it('uploads with the API key and tells sync from queued uploads', async () => {
    const file = new File(['# rules'], 'rules.md', { type: 'text/markdown' });
    expect(await uploadDocument(file, KEY)).toEqual({ kind: 'ingested', result: uploaded });
    server.use(http.post('/api/documents', () => HttpResponse.json(queuedJob, { status: 202 })));
    expect(await uploadDocument(file, KEY)).toEqual({ kind: 'queued', job: queuedJob });
    server.use(http.post('/api/documents', () => HttpResponse.json(uploadedAgain)));
    expect(await uploadDocument(file, KEY)).toEqual({ kind: 'ingested', result: uploadedAgain });
  });

  it('turns FastAPI errors into ApiError with the detail', async () => {
    const file = new File(['x'], 'a.txt');
    await expect(uploadDocument(file, 'wrong')).rejects.toMatchObject({
      status: 401,
      message: 'missing or invalid X-API-Key',
    });
    server.use(
      http.post('/api/search', () =>
        HttpResponse.json(
          { detail: [{ loc: ['body', 'query'], msg: 'String should have at least 1 character' }] },
          { status: 422 },
        ),
      ),
    );
    await expect(search('', 'bm25', 5)).rejects.toMatchObject({
      status: 422,
      message: 'String should have at least 1 character',
    });
  });

  it('reports an unreachable API and a proxy without upstream as offline', async () => {
    server.use(http.get('/api/health', () => HttpResponse.error()));
    const offline = await getHealth().catch((e: unknown) => e);
    expect(offline).toBeInstanceOf(ApiError);
    expect((offline as ApiError).offline).toBe(true);
    server.use(
      http.get('/api/health', () => new HttpResponse('<html>bad gateway</html>', { status: 502 })),
    );
    const proxied = await getHealth().catch((e: unknown) => e);
    expect((proxied as ApiError).offline).toBe(true);
    expect((proxied as ApiError).message).toMatch(/not answering/);
  });
});
