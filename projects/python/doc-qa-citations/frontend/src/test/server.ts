// Mock Service Worker handlers that fake the FastAPI service in synchronous
// ingest mode.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import { answer, documents, health, refusal, searchResponse, uploaded } from './fixtures';

export const KEY = 'test-key';

/** The API as the FastAPI service answers in synchronous ingest mode. */
export const handlers = [
  http.get('/api/health', () => HttpResponse.json(health)),
  http.get('/api/documents', () => HttpResponse.json({ documents })),
  http.post('/api/documents', ({ request }) =>
    request.headers.get('X-API-Key') === KEY
      ? HttpResponse.json(uploaded, { status: 201 })
      : HttpResponse.json({ detail: 'missing or invalid X-API-Key' }, { status: 401 }),
  ),
  http.post('/api/ask', async ({ request }) => {
    const body = (await request.json()) as { question: string };
    const reply = body.question.includes('Mars') ? refusal : answer;
    return HttpResponse.json(
      { ...reply, question: body.question },
      { headers: { 'X-Request-ID': 'req-123', 'X-Cache': 'miss' } },
    );
  }),
  http.post('/api/search', () => HttpResponse.json(searchResponse)),
];

export const server = setupServer(...handlers);
