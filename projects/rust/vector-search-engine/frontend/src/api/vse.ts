// API functions for readiness, collections, upserts, deletes, snapshots,
// compaction, search and streamed ask.
//
// Author: Animesh Kumar Dubey

import { getJSON, request, sendJSON } from './client';
import { readEventStream } from './sse';
import type {
  AskEvent,
  AskRequest,
  CollectionInfo,
  CreateCollection,
  Readiness,
  SearchQuery,
  SearchResponse,
  TextDocument,
  VectorRecord,
  WriteResponse,
} from './types';

const col = (name: string) => `/v1/collections/${encodeURIComponent(name)}`;

/** /readyz answers 503 with the same body when the store is down; both are useful here. */
export async function getReadiness(signal?: AbortSignal): Promise<Readiness> {
  const res = await fetch('/api/readyz', { signal: signal ?? null });
  if (res.status !== 200 && res.status !== 503) {
    throw new Error(`readiness check failed with HTTP ${res.status}`);
  }
  return (await res.json()) as Readiness;
}

export async function listCollections(signal?: AbortSignal): Promise<CollectionInfo[]> {
  const body = await getJSON<{ collections: CollectionInfo[] }>('/v1/collections', signal);
  return body.collections;
}

export const getCollection = (name: string, signal?: AbortSignal) =>
  getJSON<CollectionInfo>(col(name), signal);

export const createCollection = (req: CreateCollection) =>
  sendJSON<CollectionInfo>('POST', '/v1/collections', req);

/** DELETE answers 204 with no body. */
export async function deleteCollection(name: string): Promise<void> {
  await request(col(name), { method: 'DELETE' });
}

export const upsertDocuments = (name: string, documents: TextDocument[]) =>
  sendJSON<WriteResponse>('POST', `${col(name)}/documents`, { documents });

export const upsertVectors = (name: string, vectors: VectorRecord[]) =>
  sendJSON<WriteResponse>('POST', `${col(name)}/vectors`, { vectors });

export const deleteIds = (name: string, ids: string[]) =>
  sendJSON<WriteResponse>('POST', `${col(name)}/delete`, { ids });

export const snapshot = (name: string) =>
  sendJSON<{ collection: string; version: number; bytes: number }>('POST', `${col(name)}/snapshot`);

export const compact = (name: string) =>
  sendJSON<{ collection: string; removed_tombstones: number }>('POST', `${col(name)}/compact`);

/** Search, with the round trip measured in the browser next to the server's own timing. */
export async function search(
  name: string,
  q: SearchQuery,
  signal?: AbortSignal,
): Promise<SearchResponse & { clientMs: number }> {
  const started = performance.now();
  const res = await sendJSON<SearchResponse>('POST', `${col(name)}/search`, q, signal);
  return { ...res, clientMs: performance.now() - started };
}

const EVENT_TYPES = new Set(['retrieval', 'sentence', 'done', 'error']);

/**
 * POST /ask/stream: `retrieval` (sources and support), one `sentence` per answer sentence
 * that passed the citation check, then `done` with the full response. EventSource cannot
 * POST, so the body is read with fetch.
 */
export async function askStream(
  name: string,
  req: AskRequest,
  onEvent: (ev: AskEvent) => void,
  signal?: AbortSignal,
): Promise<void> {
  const res = await request(`${col(name)}/ask/stream`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json', Accept: 'text/event-stream' },
    body: JSON.stringify(req),
    signal: signal ?? null,
  });
  await readEventStream(res, (msg) => {
    if (!EVENT_TYPES.has(msg.event)) return;
    let data: unknown = msg.data;
    try {
      data = JSON.parse(msg.data);
    } catch {
      // the server's fallback error event carries plain text
    }
    onEvent({ type: msg.event, data } as AskEvent);
  });
}
