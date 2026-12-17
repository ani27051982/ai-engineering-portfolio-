// Mock Service Worker server with handlers for the readiness and admin API
// routes used in tests.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse, type JsonBodyType } from 'msw';
import { setupServer } from 'msw/node';

import {
  budgets,
  decisionPage,
  dryRun,
  info,
  policySet,
  readiness,
  stats,
  upstreams,
} from './fixtures';

export const KEY = 'test-admin-key-0001';

function authorised(request: Request): boolean {
  return request.headers.get('Authorization') === `Bearer ${KEY}`;
}

const unauthorised = () =>
  HttpResponse.json({ error: 'admin key required (Authorization: Bearer)' }, { status: 401 });

/** An admin GET route that needs the key. */
function admin(path: string, body: () => JsonBodyType) {
  return http.get(`/api/admin/${path}`, ({ request }) =>
    authorised(request) ? HttpResponse.json(body()) : unauthorised(),
  );
}

export const handlers = [
  http.get('/api/readyz', () => HttpResponse.json(readiness)),
  admin('info', () => info),
  admin('policies', () => policySet),
  admin('stats', () => stats),
  admin('budgets', () => budgets),
  admin('upstreams', () => upstreams),
  admin('decisions', () => decisionPage),
  http.get('/api/admin/decisions/:id', ({ request, params }) => {
    if (!authorised(request)) return unauthorised();
    const d = decisionPage.items.find((x) => x.id === params.id);
    return d
      ? HttpResponse.json(d)
      : HttpResponse.json({ error: 'no such decision' }, { status: 404 });
  }),
  http.post('/api/admin/dry-run', ({ request }) =>
    authorised(request) ? HttpResponse.json(dryRun) : unauthorised(),
  ),
  http.post('/api/admin/policies/reload', ({ request }) =>
    authorised(request)
      ? HttpResponse.json({ version: policySet.version, changed: false })
      : unauthorised(),
  ),
];

export const server = setupServer(...handlers);
