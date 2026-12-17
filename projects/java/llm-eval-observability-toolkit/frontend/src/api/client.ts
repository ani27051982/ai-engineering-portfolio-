// Typed fetch calls to the llmobs service: health, metrics summary, traces, alerts and
// offline runs, with ApiError for failures.
//
// Author: Animesh Kumar Dubey

import type {
  Alert,
  AlertState,
  GateVerdict,
  GroupBy,
  Health,
  MetricsSummary,
  OfflineRun,
  Trace,
  TraceFilters,
  TraceListItem,
  Window,
} from './types';

/** Same-origin prefix: Vite's dev proxy and nginx both forward /api/* to the service. */
export const API_BASE = '/api';

export class ApiError extends Error {
  /** HTTP status, or 0 when the API could not be reached at all. */
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
  }

  get offline(): boolean {
    return this.status === 0 || this.status === 502 || this.status === 504;
  }
}

/** The service answers errors as {"error": "...", "status": 404}. */
function errorOf(body: unknown): string | null {
  if (body && typeof body === 'object' && 'error' in body && typeof body.error === 'string') {
    return body.error;
  }
  return null;
}

async function json<T>(path: string): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`);
  } catch {
    throw new ApiError(0, 'The llmobs API cannot be reached. Is it running?');
  }
  if (response.ok) return (await response.json()) as T;
  let message = `${response.status} ${response.statusText}`.trim();
  try {
    message = errorOf(await response.json()) ?? message;
  } catch {
    /* not JSON: an nginx error page, for example */
  }
  if (response.status === 502 || response.status === 504)
    message = 'The llmobs API is not answering (the proxy got no response).';
  throw new ApiError(response.status, message);
}

function query(params: Record<string, string | number | null | undefined>): string {
  const q = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== null && value !== '') q.set(key, String(value));
  }
  const s = q.toString();
  return s ? `?${s}` : '';
}

/** Readiness of the service (its store is reachable); 503 when it is not ready. */
export function getReadiness(): Promise<Health> {
  return json<Health>('/readyz');
}

export function getSummary(window: Window, groupBy: GroupBy): Promise<MetricsSummary> {
  return json<MetricsSummary>(`/v1/metrics/summary${query({ window, group_by: groupBy })}`);
}

export async function listTraces(filters: TraceFilters = {}): Promise<TraceListItem[]> {
  const body = await json<{ traces: TraceListItem[] }>(
    `/v1/traces${query({
      route: filters.route,
      status: filters.status,
      min_latency_ms: filters.minLatencyMs,
      limit: filters.limit ?? 50,
    })}`,
  );
  return body.traces;
}

export function getTrace(traceId: string): Promise<Trace> {
  return json<Trace>(`/v1/traces/${encodeURIComponent(traceId)}`);
}

export async function listAlerts(state?: AlertState | ''): Promise<Alert[]> {
  const body = await json<{ alerts: Alert[] }>(`/v1/alerts${query({ state })}`);
  return body.alerts;
}

export async function listRuns(): Promise<OfflineRun[]> {
  const body = await json<{ runs: OfflineRun[] }>('/v1/offline/runs');
  return body.runs;
}

export function compareRuns(baseline: string, candidate: string): Promise<GateVerdict> {
  return json<GateVerdict>(`/v1/offline/compare${query({ baseline, candidate })}`);
}
