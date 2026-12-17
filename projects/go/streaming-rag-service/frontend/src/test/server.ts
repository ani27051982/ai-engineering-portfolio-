// Mock Service Worker handlers that fake the API, including a chunked server-
// sent events stream.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import {
  answerTokens,
  citations,
  documents,
  done,
  readiness,
  retrieval,
  searchResponse,
  sseBody,
  stats,
} from './fixtures';

export const KEY = 'test-key';

function authorised(request: Request): boolean {
  return request.headers.get('X-API-Key') === KEY;
}

const unauthorised = () => HttpResponse.json({ error: 'invalid API key' }, { status: 401 });

/** Streams a text/event-stream body in several chunks, splitting frames mid-line. */
export function sseResponse(body: string, chunkSize = 37): Response {
  const bytes = new TextEncoder().encode(body);
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (let i = 0; i < bytes.length; i += chunkSize)
        controller.enqueue(bytes.slice(i, i + chunkSize));
      controller.close();
    },
  });
  return new Response(stream, { headers: { 'Content-Type': 'text/event-stream' } });
}

export const handlers = [
  http.get('/api/readyz', () => HttpResponse.json(readiness)),
  http.get('/api/v1/stats', ({ request }) =>
    authorised(request) ? HttpResponse.json(stats) : unauthorised(),
  ),
  http.get('/api/v1/documents', ({ request }) =>
    authorised(request) ? HttpResponse.json({ documents }) : unauthorised(),
  ),
  http.post('/api/v1/search', ({ request }) =>
    authorised(request) ? HttpResponse.json(searchResponse) : unauthorised(),
  ),
  http.post('/api/v1/ask/stream', ({ request }) => {
    if (!authorised(request)) return unauthorised();
    return sseResponse(
      sseBody([
        ['retrieval', retrieval],
        ...answerTokens(),
        ['citations', citations],
        ['done', done],
      ]),
    );
  }),
];

export const server = setupServer(...handlers);
