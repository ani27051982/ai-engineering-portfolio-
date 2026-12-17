// Fetch client for the proxy API that sends the admin key and turns error
// responses into ApiError.
//
// Author: Animesh Kumar Dubey

import { getAdminKey } from '../lib/adminKey';

/** Every request goes to the same origin under /api (Vite proxy in dev, nginx in the image). */
export const API_BASE = '/api';

/** An HTTP error from the API, with the body's error message when there is one. */
export class ApiError extends Error {
  readonly status: number;
  readonly requestId: string | undefined;
  readonly retryAfter: number | undefined;

  constructor(status: number, message: string, requestId?: string, retryAfter?: number) {
    super(message);
    this.name = 'ApiError';
    this.status = status;
    this.requestId = requestId;
    this.retryAfter = retryAfter;
  }
}

function headers(extra?: HeadersInit): Headers {
  const h = new Headers(extra);
  h.set('Accept', h.get('Accept') ?? 'application/json');
  const key = getAdminKey();
  if (key) h.set('Authorization', `Bearer ${key}`);
  return h;
}

/** Extracts the message from the error bodies the backends use. */
export function errorMessage(body: unknown): string | undefined {
  if (typeof body !== 'object' || body === null) return undefined;
  const b = body as { error?: unknown; detail?: unknown; message?: unknown };
  // {"error": "..."} (Go) and {"error": {"code", "message"}} (Rust)
  if (typeof b.error === 'string') return b.error;
  if (typeof b.error === 'object' && b.error !== null) {
    const m = (b.error as { message?: unknown }).message;
    if (typeof m === 'string') return m;
  }
  // {"detail": "..."} or {"detail": [{"msg", "loc"}]} (FastAPI)
  if (typeof b.detail === 'string') return b.detail;
  if (Array.isArray(b.detail)) {
    const msgs = b.detail
      .map((d: unknown) => {
        if (typeof d !== 'object' || d === null) return undefined;
        const { msg, loc } = d as { msg?: unknown; loc?: unknown };
        if (typeof msg !== 'string') return undefined;
        const field = Array.isArray(loc) ? loc.filter((x) => x !== 'body').join('.') : '';
        return field ? `${field}: ${msg}` : msg;
      })
      .filter((m): m is string => !!m);
    if (msgs.length) return msgs.join('; ');
  }
  if (typeof b.message === 'string') return b.message;
  return undefined;
}

/** Turns a non-2xx response into an ApiError, reading the JSON error body when there is one. */
export async function toApiError(res: Response): Promise<ApiError> {
  let message = `${res.status} ${res.statusText}`.trim();
  let requestId = res.headers.get('X-Request-ID') ?? undefined;
  try {
    const body = (await res.json()) as unknown;
    message = errorMessage(body) ?? message;
    const rid = (body as { request_id?: unknown }).request_id;
    if (typeof rid === 'string') requestId = rid;
  } catch {
    // not JSON (for example a proxy error page): keep the status line
  }
  if (res.status === 502 || res.status === 503 || res.status === 504) {
    if (!message || /^\d{3}/.test(message)) message = 'The API is not reachable.';
  }
  const retry = Number(res.headers.get('Retry-After'));
  return new ApiError(
    res.status,
    message,
    requestId,
    Number.isFinite(retry) && retry > 0 ? retry : undefined,
  );
}

export async function request(path: string, init: RequestInit = {}): Promise<Response> {
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, { ...init, headers: headers(init.headers) });
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') throw err;
    throw new ApiError(0, 'The API is not reachable. Is the backend running?');
  }
  if (!res.ok) throw await toApiError(res);
  return res;
}

export async function getJSON<T>(path: string, signal?: AbortSignal): Promise<T> {
  const res = await request(path, { signal: signal ?? null });
  return (await res.json()) as T;
}

export async function sendJSON<T>(
  method: 'POST' | 'PUT' | 'DELETE',
  path: string,
  body?: unknown,
  signal?: AbortSignal,
): Promise<T> {
  const init: RequestInit = { method, signal: signal ?? null };
  if (body !== undefined) {
    init.body = JSON.stringify(body);
    init.headers = { 'Content-Type': 'application/json' };
  }
  const res = await request(path, init);
  return (await res.json()) as T;
}

/** A short, human readable description of any error thrown by the client. */
export function describeError(err: unknown): string {
  if (err instanceof ApiError) {
    if (err.status === 401 || err.status === 403)
      return `${err.message}. Set the admin key in Settings.`;
    if (err.status === 429 && err.retryAfter)
      return `${err.message}; retry in ${err.retryAfter} s.`;
    return err.message;
  }
  if (err instanceof Error) return err.message;
  return String(err);
}
