// Test helpers: a fetch mock that records API calls and a renderPage wrapper
// with router and query client.
//
// Author: Animesh Kumar Dubey

import { QueryClient, QueryClientProvider } from '@tanstack/react-query';
import { render } from '@testing-library/react';
import type { ReactElement } from 'react';
import { MemoryRouter, Route, Routes } from 'react-router';
import { vi } from 'vitest';
import type { Me } from '../api/types';
import { LOCAL_USER, MeContext } from '../lib/session';

export interface RecordedCall {
  method: string;
  path: string;
  headers: Record<string, string>;
  body: unknown;
}

type Reply = { status?: number; body?: unknown; headers?: Record<string, string> };
type Handler = (call: RecordedCall) => unknown;

const REPLY_KEYS = new Set(['status', 'body', 'headers']);

/** A Reply has a numeric status and no keys besides status, body and headers. */
function isReply(value: unknown): value is Reply {
  if (value === null || typeof value !== 'object') return false;
  const record = value as Record<string, unknown>;
  return (
    typeof record.status === 'number' && Object.keys(record).every((key) => REPLY_KEYS.has(key))
  );
}

/**
 * Replaces fetch with a table of routes keyed by "METHOD /api/path" (query string included when
 * the key has one, else ignored). A handler returns a Reply ({status, body, headers}) or a plain
 * body for 200. Unmatched requests fail the test loudly.
 */
export function mockApi(routes: Record<string, unknown>) {
  const calls: RecordedCall[] = [];
  const fetchMock = vi.fn((input: RequestInfo | URL, init: RequestInit = {}): Promise<Response> => {
    const raw = typeof input === 'string' ? input : input instanceof URL ? input.href : input.url;
    const url = new URL(raw, 'http://ui.test');
    const method = (init.method ?? 'GET').toUpperCase();
    const headers = Object.fromEntries(new Headers(init.headers).entries());
    const body = typeof init.body === 'string' ? (JSON.parse(init.body) as unknown) : null;
    const call: RecordedCall = { method, path: url.pathname + url.search, headers, body };
    calls.push(call);
    const route =
      routes[`${method} ${url.pathname}${url.search}`] ?? routes[`${method} ${url.pathname}`];
    if (route === undefined)
      throw new Error(`unmocked request: ${method} ${url.pathname}${url.search}`);
    const result = typeof route === 'function' ? (route as Handler)(call) : route;
    const reply: Reply = isReply(result) ? result : { body: result };
    return Promise.resolve(
      new Response(reply.body === undefined ? null : JSON.stringify(reply.body), {
        status: reply.status ?? 200,
        headers: { 'content-type': 'application/json', ...reply.headers },
      }),
    );
  });
  vi.stubGlobal('fetch', fetchMock);
  return { calls, fetchMock };
}

/** Renders a page inside the providers the app uses, at the given URL and for the given person. */
export function renderPage(
  element: ReactElement,
  { path = '/', route = '/', me = LOCAL_USER }: { path?: string; route?: string; me?: Me } = {},
) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
  });
  return render(
    <QueryClientProvider client={client}>
      <MeContext value={me}>
        <MemoryRouter initialEntries={[path]}>
          <Routes>
            <Route path={route} element={element} />
            <Route path="*" element={<p>navigated away</p>} />
          </Routes>
        </MemoryRouter>
      </MeContext>
    </QueryClientProvider>,
  );
}
