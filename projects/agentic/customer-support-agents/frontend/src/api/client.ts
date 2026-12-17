// Author: Animesh Kumar Dubey

/** Typed client for the customer support API. All requests go to one origin under /api. */
import { getConsoleKey } from '../lib/consoleKey';
import type {
  Approval,
  AuditVerification,
  Conversation,
  ConversationStatus,
  ConversationView,
  EvalRun,
  Meta,
  Readiness,
  Stats,
} from './types';

export const API_BASE: string = (import.meta.env.VITE_API_BASE as string | undefined) ?? '/api';

export class ApiError extends Error {
  constructor(
    readonly status: number,
    message: string,
  ) {
    super(message);
    this.name = 'ApiError';
  }
  /** The console endpoints refused the key (401) or are switched off on the server (503). */
  get needsConsoleKey(): boolean {
    return this.status === 401 || this.status === 503;
  }
}

export const OFFLINE_MESSAGE =
  'The support API is not reachable. Start it with `npm run dev` in the project folder, or check the API_UPSTREAM of the UI container.';

interface RequestOptions {
  method?: 'GET' | 'POST';
  body?: unknown;
  console?: boolean;
  headers?: Record<string, string>;
  signal?: AbortSignal;
}

export function buildHeaders(opts: { console?: boolean; json?: boolean } = {}): Headers {
  const headers = new Headers({ accept: 'application/json' });
  if (opts.json) headers.set('content-type', 'application/json');
  const key = getConsoleKey();
  if (opts.console && key) headers.set('x-console-key', key);
  return headers;
}

async function errorFrom(res: Response): Promise<ApiError> {
  let message = `${res.status} ${res.statusText}`.trim();
  try {
    const body = (await res.json()) as { error?: unknown };
    if (typeof body.error === 'string') message = body.error;
  } catch {
    // not JSON: keep the status line
  }
  if (res.status === 502 || res.status === 504) message = OFFLINE_MESSAGE;
  return new ApiError(res.status, message);
}

export async function request<T>(path: string, opts: RequestOptions = {}): Promise<T> {
  const headers = buildHeaders({ console: opts.console ?? false, json: opts.body !== undefined });
  for (const [k, v] of Object.entries(opts.headers ?? {})) headers.set(k, v);
  let res: Response;
  try {
    res = await fetch(`${API_BASE}${path}`, {
      method: opts.method ?? 'GET',
      headers,
      ...(opts.body !== undefined ? { body: JSON.stringify(opts.body) } : {}),
      ...(opts.signal ? { signal: opts.signal } : {}),
    });
  } catch (err) {
    if (err instanceof DOMException && err.name === 'AbortError') throw err;
    throw new ApiError(0, OFFLINE_MESSAGE);
  }
  if (!res.ok) throw await errorFrom(res);
  return (await res.json()) as T;
}

export const api = {
  meta: () => request<Meta>('/meta'),
  ready: () => request<Readiness>('/readyz'),
  createConversation: (customerName?: string) =>
    request<Conversation>('/conversations', {
      method: 'POST',
      body: customerName ? { customer_name: customerName } : {},
    }),
  conversation: (id: string, asConsole = false) =>
    request<ConversationView>(`/conversations/${encodeURIComponent(id)}`, { console: asConsole }),
  conversations: (status?: ConversationStatus) =>
    request<{ conversations: Conversation[] }>(
      `/conversations?limit=100${status ? `&status=${status}` : ''}`,
      { console: true },
    ).then((r) => r.conversations),
  approvals: (status?: Approval['status']) =>
    request<{ approvals: Approval[] }>(`/approvals${status ? `?status=${status}` : ''}`, {
      console: true,
    }).then((r) => r.approvals),
  decideApproval: (id: string, decision: 'approve' | 'reject', note?: string, reviewer?: string) =>
    request<{ approval: Approval }>(`/approvals/${encodeURIComponent(id)}`, {
      method: 'POST',
      console: true,
      body: { decision, ...(note ? { note } : {}), ...(reviewer ? { reviewer } : {}) },
    }),
  stats: () => request<Stats>('/stats', { console: true }),
  auditVerify: () => request<AuditVerification>('/audit/verify', { console: true }),
  /** The latest saved evaluation, or null when none has been run. */
  latestEval: async (): Promise<EvalRun | null> => {
    try {
      return await request<EvalRun>('/eval/runs/latest', { console: true });
    } catch (err) {
      if (err instanceof ApiError && err.status === 404) return null;
      throw err;
    }
  },
  runEval: () => request<EvalRun>('/eval/runs', { method: 'POST', console: true }),
};
