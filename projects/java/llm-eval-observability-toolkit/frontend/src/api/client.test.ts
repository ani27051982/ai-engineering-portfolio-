// Tests for the API client: query strings, JSON parsing and turning error
// responses into ApiError.
//
// Author: Animesh Kumar Dubey

import { http, HttpResponse } from 'msw';
import { describe, expect, it } from 'vitest';

import { server } from '../test/server';
import { ApiError, compareRuns, getTrace, listAlerts, listTraces } from './client';

describe('API client', () => {
  it('sends only the filters that are set', async () => {
    let seen = '';
    server.use(
      http.get('/api/v1/traces', ({ request }) => {
        seen = new URL(request.url).search;
        return HttpResponse.json({ traces: [] });
      }),
    );
    await listTraces({ route: 'rag.answer', status: '', minLatencyMs: 2500 });
    expect(seen).toBe('?route=rag.answer&min_latency_ms=2500&limit=50');
  });

  it('unwraps list responses', async () => {
    const alerts = await listAlerts('resolved');
    expect(alerts.map((a) => a.rule)).toEqual(['invoice-error-rate']);
    const verdict = await compareRuns('offline-pro', 'offline-lite');
    expect(verdict.failures).toEqual(['pass_rate', 'evaluator:json_schema']);
  });

  it('turns an error body into ApiError with its status', async () => {
    const err = await getTrace('missing').catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).status).toBe(404);
    expect((err as ApiError).message).toBe('trace not found');
  });

  it('reports an unreachable API as offline', async () => {
    server.use(http.get('/api/v1/alerts', () => HttpResponse.error()));
    const err = await listAlerts().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(ApiError);
    expect((err as ApiError).offline).toBe(true);
    expect((err as ApiError).message).toMatch(/cannot be reached/);
  });

  it('explains a proxy that gets no answer', async () => {
    server.use(http.get('/api/v1/alerts', () => new HttpResponse('Bad Gateway', { status: 502 })));
    const err = (await listAlerts().catch((e: unknown) => e)) as ApiError;
    expect(err.status).toBe(502);
    expect(err.message).toMatch(/not answering/);
  });
});
