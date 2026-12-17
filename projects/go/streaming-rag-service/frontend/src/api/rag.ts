// Typed calls to the RAG API: readiness, stats, documents, search and the
// streaming ask endpoint.
//
// Author: Animesh Kumar Dubey

import { getJSON, request, sendJSON } from './client';
import { readEventStream } from './sse';
import type {
  AskEvent,
  AskRequest,
  DocumentInput,
  DocumentRecord,
  Readiness,
  SearchRequest,
  SearchResponse,
  Stats,
  SubmitResult,
} from './types';

/** /readyz answers 503 with the same body when a dependency is down; both are useful here. */
export async function getReadiness(signal?: AbortSignal): Promise<Readiness> {
  const res = await fetch('/api/readyz', { signal: signal ?? null });
  if (res.status !== 200 && res.status !== 503) {
    throw new Error(`readiness check failed with HTTP ${res.status}`);
  }
  return (await res.json()) as Readiness;
}

export const getStats = (signal?: AbortSignal) => getJSON<Stats>('/v1/stats', signal);

export async function listDocuments(signal?: AbortSignal): Promise<DocumentRecord[]> {
  const body = await getJSON<{ documents: DocumentRecord[] | null }>('/v1/documents', signal);
  return body.documents ?? [];
}

export const getDocument = (id: string, signal?: AbortSignal) =>
  getJSON<DocumentRecord>(`/v1/documents/${encodeURIComponent(id)}?body=true`, signal);

export const submitDocument = (doc: DocumentInput) =>
  sendJSON<SubmitResult>('POST', '/v1/documents', doc);

export const deleteDocument = (id: string) =>
  sendJSON<{ deleted: string; revision: number }>(
    'DELETE',
    `/v1/documents/${encodeURIComponent(id)}`,
  );

export const search = (req: SearchRequest, signal?: AbortSignal) =>
  sendJSON<SearchResponse>('POST', '/v1/search', req, signal);

const EVENT_TYPES = new Set(['retrieval', 'token', 'citations', 'done', 'error']);

/**
 * POST /v1/ask/stream. The API streams retrieval, token..., citations and done events;
 * EventSource cannot POST, so the body is read with fetch. Errors before the stream starts
 * are thrown as ApiError; an error after it started arrives as an "error" event.
 */
export async function askStream(
  req: AskRequest,
  onEvent: (ev: AskEvent) => void,
  signal?: AbortSignal,
): Promise<void> {
  const res = await request('/v1/ask/stream', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
    body: JSON.stringify(req),
    signal: signal ?? null,
  });
  await readEventStream(res, (msg) => {
    if (!EVENT_TYPES.has(msg.event)) return;
    onEvent({ type: msg.event, data: JSON.parse(msg.data) as unknown } as AskEvent);
  });
}
