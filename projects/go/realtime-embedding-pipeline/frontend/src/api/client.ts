// Fetch wrapper for the API that adds the API key header and turns error
// responses into ApiError.
//
// Author: Animesh Kumar Dubey

import { getApiKey } from '../lib/apiKey';

/** Every request goes to the same origin under /api (Vite proxy in dev, nginx in the image). */
export const API_BASE = '/api';

/** An HTTP error from the API, with the body's message when there is one. */
export class ApiError extends Error {
  readonly status: number;
  readonly code: string | undefined;
  readonly requestId: string | undefined;
  readonly retryAfter: number | undefined;

  constructor(
    status: number,
    message: string,
    opts: { code?: string; requestId?: string; retryAfter?: number } = {},
  ) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.code = opts.code;
    this.requestId = opts.requestId;
    this.retryAfter = opts.retryAfter;
  }
}

/** A 503 of /readyz is an answer, not an error: it says which check failed. */
export async function getReadiness<T>(path: string, signal?: AbortSignal): Promise<T> {
  const res = await send(path, { signal: signal ?? null });
  if (res.status === 503) {
    const body: unknown = await res
      .clone()
      .json()
      .catch(() => null);
    if (typeof body === 'object' && body !== null && 'checks' in body) return body as T;
  }
  if (!res.ok) throw await toApiError(res);
  return (await res.json()) as T;
}

/** The Go API answers every error with {"error": code, "message": text, "request_id"}. */
interface ErrorBody {
  error?: unknown;
  message?: unknown;
  request_id?: unknown;
}

function str(v: unknown): string | undefined {
  return typeof v === 'string' && v !== '' ? v : undefined;
}

/** Turns a non-2xx response into an ApiError, reading the JSON error body when there is one. */
export async function toApiError(res: Response): Promise<ApiError> {
  let message = `${res.status} ${res.statusText}`.trim();
  let code: string | undefined;
  let requestId = res.headers.get('X-Request-ID') ?? undefined;
  try {
    const body = (await res.json()) as ErrorBody;
    code = str(body.error);
    message = str(body.message) ?? code ?? message;
    requestId = str(body.request_id) ?? requestId;
  } catch {
    // not JSON (for example a proxy error page): keep the status line
  }
  if ((res.status === 502 || res.status === 503 || res.status === 504) && !code) {
    message = 'The API is not reachable.';
  }
  const retry = Number(res.headers.get('Retry-After'));
  const opts: { code?: string; requestId?: string; retryAfter?: number } = {};
  if (code) opts.code = code;
  if (requestId) opts.requestId = requestId;
  if (Number.isFinite(retry) && retry > 0) opts.retryAfter = retry;
  return new ApiError(res.status, message, opts);
}

async function send(path: string, init: RequestInit): Promise<Response> {
  const headers = new Headers(init.headers);
  headers.set('Accept', 'application/json');
  const key = getApiKey();
  if (key) headers.set('X-API-Key', key);
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, { ...init, headers });
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') throw err;
    throw new ApiError(0, 'The API is not reachable. Is the backend running?');
  }
  return res;
}

export async function request(path: string, init: RequestInit = {}): Promise<Response> {
  const res = await send(path, init);
  if (!res.ok) throw await toApiError(res);
  return res;
}

export async function getJSON<T>(path: string, signal?: AbortSignal): Promise<T> {
  const res = await request(path, { signal: signal ?? null });
  return (await res.json()) as T;
}

export async function postJSON<T>(path: string, body: unknown, signal?: AbortSignal): Promise<T> {
  const res = await request(path, {
    method: 'POST',
    body: JSON.stringify(body),
    headers: { 'Content-Type': 'application/json' },
    signal: signal ?? null,
  });
  return (await res.json()) as T;
}

/** A short, human readable description of any error thrown by the client. */
export function describeError(err: unknown): string {
  if (err instanceof ApiError) {
    if (err.status === 401) return `${err.message}. Set an API key in Settings.`;
    if (err.status === 429 && err.retryAfter)
      return `${err.message}; retry in ${err.retryAfter} s.`;
    return err.message;
  }
  if (err instanceof Error) return err.message;
  return String(err);
}
