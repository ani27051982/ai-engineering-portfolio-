// Mock Service Worker server for frontend tests, with fixture handlers and a
// chunked SSE response helper.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { setupServer } from 'msw/node';

import type { AgentEvent } from '../api/types';
import {
  awaitingView,
  conversations,
  evalRun,
  handedOffView,
  meta,
  pendingApproval,
  stats,
} from './fixtures';

export const KEY = 'test-console-key';

/** Streams events as text/event-stream in small chunks that split frames mid-line. */
export function sseResponse(events: AgentEvent[], chunkSize = 37): Response {
  const body = events
    .map((e) => `event: ${e.type}\ndata: ${JSON.stringify(e)}\n\n`)
    .join(': ping\n\n');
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

const consoleOnly = (request: Request) =>
  request.headers.get('x-console-key') === KEY
    ? null
    : HttpResponse.json({ error: 'missing or wrong X-Console-Key' }, { status: 401 });

const views = new Map([awaitingView, handedOffView].map((v) => [v.conversation.id, v]));

export const handlers = [
  http.get('/api/meta', () => HttpResponse.json(meta)),
  http.get('/api/readyz', () =>
    HttpResponse.json({ status: 'ready', checks: { store: 'ok', platform: 'ok' } }),
  ),
  http.get('/api/stats', ({ request }) => consoleOnly(request) ?? HttpResponse.json(stats)),
  http.get(
    '/api/audit/verify',
    ({ request }) => consoleOnly(request) ?? HttpResponse.json({ ok: true, entries: 57 }),
  ),
  http.get('/api/conversations', ({ request }) => {
    const denied = consoleOnly(request);
    if (denied) return denied;
    const status = new URL(request.url).searchParams.get('status');
    return HttpResponse.json({
      conversations: conversations.filter((c) => !status || c.status === status),
    });
  }),
  http.get('/api/conversations/:id', ({ params, request }) => {
    const view = views.get(String(params.id));
    if (!view) return HttpResponse.json({ error: 'conversation not found' }, { status: 404 });
    if (request.headers.get('x-console-key') === KEY) return HttpResponse.json(view);
    return HttpResponse.json({
      conversation: view.conversation,
      messages: view.messages,
      typing: null,
    });
  }),
  http.get('/api/approvals', ({ request }) => {
    const denied = consoleOnly(request);
    if (denied) return denied;
    const status = new URL(request.url).searchParams.get('status');
    return HttpResponse.json({
      approvals: [pendingApproval].filter((a) => !status || a.status === status),
    });
  }),
  http.get(
    '/api/eval/runs/latest',
    ({ request }) => consoleOnly(request) ?? HttpResponse.json(evalRun),
  ),
];

export const server = setupServer(...handlers);
