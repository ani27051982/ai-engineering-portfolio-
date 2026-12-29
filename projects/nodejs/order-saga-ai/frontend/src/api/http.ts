// Author: Animesh Kumar Dubey

/**
 * The one place the UI talks HTTP. Every request goes to /api on the page's own origin; Vite
 * (development) or the sign-in gateway forwards it to the backend, so the browser needs no CORS.
 */
export const API_BASE = '/api';

/** What we say when nobody answers. Anybody who does answer, the gateway included, says why itself. */
export const UNREACHABLE = 'The API is not reachable';

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
    readonly body: unknown,
  ) {
    super(message);
    this.name = 'ApiError';
  }
}

export interface ApiResponse<T> {
  status: number;
  headers: Headers;
  data: T;
}

function messageFrom(body: unknown, status: number): string {
  if (body && typeof body === 'object') {
    const b = body as { message?: unknown; error?: unknown; detail?: unknown };
    // The gateway's own answers, such as "Sign in first" or "too many requests".
    if (typeof b.detail === 'string') return b.detail;
    if (typeof b.message === 'string') return b.message;
    if (typeof b.error === 'string') return b.error;
    if (b.error && typeof b.error === 'object' && 'message' in b.error)
      return String(b.error.message);
  }
  if (status === 502 || status === 503 || status === 504) return UNREACHABLE;
  return `Request failed with HTTP ${status}`;
}

async function readBody(res: Response): Promise<unknown> {
  const text = await res.text();
  if (!text) return null;
  try {
    return JSON.parse(text) as unknown;
  } catch {
    return text;
  }
}

/**
 * The gateway answers a change only when its own cookie comes back in this header, which another
 * site cannot do. Without a gateway there is no cookie and no header.
 */
function forgeryToken(): string | undefined {
  return /(?:^|; )XSRF-TOKEN=([^;]+)/.exec(document.cookie)?.[1];
}

/** Sends a request and returns status, headers and the parsed body, whatever the status. */
export async function request<T>(
  path: string,
  init: RequestInit = {},
  base = API_BASE,
): Promise<ApiResponse<T>> {
  const headers = new Headers(init.headers);
  if (!headers.has('accept')) headers.set('accept', 'application/json');
  const token = forgeryToken();
  if (token && init.method && init.method !== 'GET') headers.set('x-xsrf-token', token);
  let res: Response;
  try {
    res = await fetch(`${base}${path}`, { ...init, headers });
  } catch {
    throw new ApiError(0, UNREACHABLE, null);
  }
  return { status: res.status, headers: res.headers, data: (await readBody(res)) as T };
}

/** Like request, but a non-2xx status throws an ApiError carrying the server's message. */
export async function requestOk<T>(path: string, init: RequestInit = {}): Promise<ApiResponse<T>> {
  const res = await request<T>(path, init);
  if (res.status < 200 || res.status >= 300) {
    throw new ApiError(res.status, messageFrom(res.data, res.status), res.data);
  }
  return res;
}

export async function getJson<T>(path: string, init: RequestInit = {}): Promise<T> {
  return (await requestOk<T>(path, init)).data;
}

export function query(params: Record<string, string | number | undefined>): string {
  const search = new URLSearchParams();
  for (const [k, v] of Object.entries(params))
    if (v !== undefined && v !== '') search.set(k, String(v));
  const s = search.toString();
  return s ? `?${s}` : '';
}
