// MSW mock server for tests with API key checks, fixture handlers and a chunked
// event stream helper.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import {
  done,
  larkspur,
  readiness,
  retrieval,
  searchResponse,
  sentence,
  sseBody,
  vecs,
} from './fixtures';

export const KEY = 'test-key';

function authorised(request: Request): boolean {
  return request.headers.get('X-API-Key') === KEY;
}

const unauthorised = () =>
  HttpResponse.json(
    { error: { code: 'unauthorized', message: 'missing or invalid API key' } },
    { status: 401 },
  );

/** Streams a text/event-stream body in several chunks, splitting frames mid-line. */
export function sseResponse(body: string, chunkSize = 41): Response {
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
  http.get('/api/v1/collections', ({ request }) =>
    authorised(request) ? HttpResponse.json({ collections: [larkspur, vecs] }) : unauthorised(),
  ),
  http.get('/api/v1/collections/:name', ({ request, params }) => {
    if (!authorised(request)) return unauthorised();
    const c = [larkspur, vecs].find((x) => x.name === params.name);
    return c
      ? HttpResponse.json(c)
      : HttpResponse.json(
          { error: { code: 'not_found', message: `collection ${String(params.name)} not found` } },
          { status: 404 },
        );
  }),
  http.post('/api/v1/collections/:name/search', ({ request }) =>
    authorised(request) ? HttpResponse.json(searchResponse) : unauthorised(),
  ),
  http.post('/api/v1/collections/:name/ask/stream', ({ request }) =>
    authorised(request)
      ? sseResponse(
          sseBody([
            ['retrieval', retrieval],
            ['sentence', sentence],
            ['done', done],
          ]),
        )
      : unauthorised(),
  ),
];

export const server = setupServer(...handlers);
