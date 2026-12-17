// MSW mock server for tests with API key checks and handlers that return
// fixture responses.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import {
  dlq,
  entityList,
  history,
  searchResponse,
  similar,
  stats,
  suggestions,
  ticket,
} from './fixtures';

export const KEY = 'test-key';

function authorised(request: Request): boolean {
  return request.headers.get('X-API-Key') === KEY;
}

const unauthorised = () =>
  HttpResponse.json(
    { error: 'unauthorized', message: 'send an API key in the X-API-Key header' },
    { status: 401 },
  );

const notFound = () =>
  HttpResponse.json(
    { error: 'not_found', message: 'no such entity for this tenant', request_id: 'r1' },
    { status: 404 },
  );

export const handlers = [
  http.get('/api/readyz', () => HttpResponse.json({ ready: true, checks: { store: 'ok' } })),
  http.get('/api/v1/stats', ({ request }) =>
    authorised(request) ? HttpResponse.json(stats) : unauthorised(),
  ),
  http.get('/api/v1/entities', ({ request }) =>
    authorised(request) ? HttpResponse.json(entityList) : unauthorised(),
  ),
  http.get('/api/v1/entities/:id', ({ request, params }) => {
    if (!authorised(request)) return unauthorised();
    return params.id === ticket.entity_id ? HttpResponse.json(ticket) : notFound();
  }),
  http.get('/api/v1/entities/:id/history', ({ request }) =>
    authorised(request) ? HttpResponse.json(history) : unauthorised(),
  ),
  http.get('/api/v1/tickets/:id/similar', ({ request }) =>
    authorised(request) ? HttpResponse.json(similar) : unauthorised(),
  ),
  http.get('/api/v1/tickets/:id/suggestions', ({ request }) =>
    authorised(request) ? HttpResponse.json(suggestions) : unauthorised(),
  ),
  http.post('/api/v1/search', ({ request }) =>
    authorised(request) ? HttpResponse.json(searchResponse) : unauthorised(),
  ),
  http.post('/api/v1/suggest', ({ request }) =>
    authorised(request)
      ? HttpResponse.json({ ...suggestions, entity_id: undefined })
      : unauthorised(),
  ),
  http.get('/api/v1/dlq', ({ request }) =>
    authorised(request) ? HttpResponse.json(dlq) : unauthorised(),
  ),
];

export const server = setupServer(...handlers);
