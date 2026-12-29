// MSW mock server handlers for the API used in frontend tests, including a
// chunked SSE response helper.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import {
  auditApproved,
  awaiting,
  incidents,
  injection,
  readiness,
  scenarios,
  traceBody,
} from './fixtures';

/** Of all incidents in the store, of which the API returns only the newest. */
export const counts = { awaiting_approval: 1, mitigated: 412, escalated: 0 };

export const KEY = 'test-approver-key';

/** Streams a text/event-stream body in several chunks, splitting frames mid-line. */
export function sseResponse(body: string, chunkSize = 53): Response {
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

const byId = new Map([awaiting, injection].map((d) => [d.incident.id, d]));

export const handlers = [
  http.get('/api/readyz', () => HttpResponse.json(readiness)),
  http.get('/api/scenarios', () => HttpResponse.json({ scenarios })),
  http.get('/api/incidents', ({ request }) => {
    const status = new URL(request.url).searchParams.get('status');
    return HttpResponse.json({
      incidents: incidents.filter((i) => !status || i.status === status),
      counts,
    });
  }),
  http.get('/api/incidents/:id', ({ params }) => {
    const d = byId.get(String(params.id));
    return d
      ? HttpResponse.json(d)
      : HttpResponse.json({ detail: 'incident not found' }, { status: 404 });
  }),
  http.get('/api/incidents/:id/stream', ({ params }) => {
    const d = byId.get(String(params.id));
    return d
      ? sseResponse(traceBody(d, d.incident.status))
      : HttpResponse.json({ detail: 'incident not found' }, { status: 404 });
  }),
  http.get('/api/incidents/:id/audit', () => HttpResponse.json(auditApproved)),
];

export const server = setupServer(...handlers);
