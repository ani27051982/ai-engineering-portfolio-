// Typed fetch calls to the FastAPI service: health, documents, upload, ask and
// search, with ApiError.
//
// Author: Animesh Kumar Dubey

import type {
  Answer,
  AskResponse,
  DocumentEntry,
  Health,
  IngestJob,
  IngestResult,
  Mode,
  SearchResponse,
  UploadResult,
} from './types';

/** Same-origin prefix: Vite's dev proxy and nginx both forward /api/* to the FastAPI service. */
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

function detailOf(body: unknown): string | null {
  if (body && typeof body === 'object' && 'detail' in body) {
    const detail = body.detail;
    if (typeof detail === 'string') return detail;
    // FastAPI validation errors: a list of {loc, msg}.
    if (Array.isArray(detail))
      return detail
        .map((d: unknown) => (d && typeof d === 'object' && 'msg' in d ? String(d.msg) : ''))
        .filter(Boolean)
        .join('; ');
  }
  return null;
}

async function request(path: string, init: RequestInit = {}): Promise<Response> {
  let response: Response;
  try {
    response = await fetch(`${API_BASE}${path}`, init);
  } catch {
    throw new ApiError(0, 'The Document Q&A API cannot be reached. Is it running?');
  }
  if (response.ok) return response;
  let message = `${response.status} ${response.statusText}`.trim();
  try {
    message = detailOf(await response.json()) ?? message;
  } catch {
    /* not JSON: an nginx error page, for example */
  }
  if (response.status === 502 || response.status === 504)
    message = 'The Document Q&A API is not answering (the proxy got no response).';
  throw new ApiError(response.status, message);
}

async function json<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await request(path, init);
  return (await response.json()) as T;
}

function postJson(body: unknown): RequestInit {
  return {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  };
}

export function getHealth(): Promise<Health> {
  return json<Health>('/health');
}

export async function listDocuments(): Promise<DocumentEntry[]> {
  const body = await json<{ documents: DocumentEntry[] }>('/documents');
  return body.documents;
}

export function getDocument(id: string): Promise<DocumentEntry> {
  return json<DocumentEntry>(`/documents/${encodeURIComponent(id)}`);
}

/** Upload needs the API key (X-API-Key). Sync mode answers 201/200 with the document,
 * Kafka mode 202 with an ingest job to poll. */
export async function uploadDocument(file: File, apiKey: string): Promise<UploadResult> {
  const form = new FormData();
  form.append('file', file);
  const response = await request('/documents', {
    method: 'POST',
    headers: { 'X-API-Key': apiKey },
    body: form,
  });
  if (response.status === 202) return { kind: 'queued', job: (await response.json()) as IngestJob };
  const body = (await response.json()) as IngestResult | (IngestJob & { created: false });
  if ('chunks' in body) return { kind: 'ingested', result: body };
  return { kind: 'queued', job: body };
}

export interface AskParams {
  question: string;
  mode?: Mode | undefined;
  k?: number | undefined;
}

export async function ask({ question, mode, k }: AskParams): Promise<AskResponse> {
  const response = await request('/ask', postJson({ question, mode, k }));
  return {
    answer: (await response.json()) as Answer,
    requestId: response.headers.get('X-Request-ID'),
    cache: response.headers.get('X-Cache'),
  };
}

export function search(query: string, mode: Mode, k: number): Promise<SearchResponse> {
  return json<SearchResponse>('/search', postJson({ query, mode, k }));
}
