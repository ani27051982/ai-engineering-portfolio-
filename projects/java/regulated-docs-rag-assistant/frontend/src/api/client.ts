/**
 * Typed fetch calls to the Java API (ask, search, chunk, eval) with one error type.
 *
 * @author Animesh Kumar Dubey
 */
import type { AskResponse, ChunkView, EvalReport, Mode, SearchResponse } from './types';

/** Same-origin prefix: Vite's dev proxy and nginx both forward /api/* to the Java service. */
export const API_BASE = '/api';

export class ApiError extends Error {
  /** HTTP status, or 0 when the API could not be reached at all. */
  readonly status: number;
  /** The service's error code, for example rate_limited or not_found. */
  readonly code: string | null;

  constructor(status: number, message: string, code: string | null = null) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = code;
  }

  get offline(): boolean {
    return this.status === 0 || this.status === 502 || this.status === 504;
  }
}

function field(body: unknown, key: string): string | null {
  if (body && typeof body === 'object' && key in body) {
    const value = (body as Record<string, unknown>)[key];
    return typeof value === 'string' ? value : null;
  }
  return null;
}

async function request<T>(path: string, init: RequestInit = {}): Promise<T> {
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, init);
  } catch {
    throw new ApiError(0, 'The assistant API cannot be reached. Is it running?');
  }
  if (response.ok) return (await response.json()) as T;
  let message = `${response.status} ${response.statusText}`.trim();
  let code: string | null = null;
  try {
    const body: unknown = await response.json();
    message = field(body, 'message') ?? message;
    code = field(body, 'error');
  } catch {
    /* not JSON: an nginx error page, for example */
  }
  if (response.status === 502 || response.status === 504)
    message = 'The assistant API is not answering (the proxy got no response).';
  throw new ApiError(response.status, message, code);
}

function postJson(body: unknown): RequestInit {
  return {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  };
}

/** An empty as-of date means "today" on the server. */
export function ask(question: string, asOf: string): Promise<AskResponse> {
  return request<AskResponse>('/v1/ask', postJson({ question, as_of: asOf || null }));
}

export function search(
  query: string,
  mode: Mode,
  k: number,
  asOf: string,
): Promise<SearchResponse> {
  return request<SearchResponse>('/v1/search', postJson({ query, mode, k, as_of: asOf || null }));
}

export function getChunk(chunkId: string): Promise<ChunkView> {
  return request<ChunkView>(`/v1/chunks/${encodeURIComponent(chunkId)}`);
}

/** The last evaluation report, or null when none has run since the service started. */
export async function lastEval(): Promise<EvalReport | null> {
  try {
    return await request<EvalReport>('/v1/eval/last');
  } catch (e) {
    if (e instanceof ApiError && e.status === 404) return null;
    throw e;
  }
}

export function runEval(config: 'default' | 'degraded'): Promise<EvalReport> {
  return request<EvalReport>('/v1/eval/run', postJson({ config, k: 5 }));
}
