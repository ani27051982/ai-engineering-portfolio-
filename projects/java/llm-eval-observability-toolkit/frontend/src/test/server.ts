// Mock Service Worker handlers that fake the llmobs read API for the tests.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import {
  alerts,
  failedGate,
  runs,
  summaryByModel,
  summaryByRoute,
  trace,
  traces,
} from './fixtures';

export const handlers = [
  http.get('/api/readyz', () => HttpResponse.json({ status: 'ready' })),
  http.get('/api/v1/metrics/summary', ({ request }) => {
    const groupBy = new URL(request.url).searchParams.get('group_by');
    return HttpResponse.json(groupBy === 'route' ? summaryByRoute : summaryByModel);
  }),
  http.get('/api/v1/traces', ({ request }) => {
    const status = new URL(request.url).searchParams.get('status');
    return HttpResponse.json({
      traces: status ? traces.filter((t) => t.status === status) : traces,
    });
  }),
  http.get('/api/v1/traces/:traceId', ({ params }) =>
    params.traceId === trace.trace_id
      ? HttpResponse.json(trace)
      : HttpResponse.json({ error: 'trace not found', status: 404 }, { status: 404 }),
  ),
  http.get('/api/v1/alerts', ({ request }) => {
    const state = new URL(request.url).searchParams.get('state');
    return HttpResponse.json({ alerts: state ? alerts.filter((a) => a.state === state) : alerts });
  }),
  http.get('/api/v1/offline/runs', () => HttpResponse.json({ runs })),
  http.get('/api/v1/offline/compare', () => HttpResponse.json(failedGate)),
];

export const server = setupServer(...handlers);
