// Author: Animesh Kumar Dubey

// One function per route of the Go API (internal/api/api.go).
import { getJSON, getReadiness, postJSON } from './client';
import type {
  DLQList,
  Entity,
  EntityList,
  HistoryResponse,
  Kind,
  Readiness,
  SearchRequest,
  SearchResponse,
  SimilarResponse,
  StatsResponse,
  SuggestRequest,
  SuggestResponse,
} from './types';

const enc = encodeURIComponent;

export const api = {
  readiness: (signal?: AbortSignal) => getReadiness<Readiness>('/readyz', signal),
  stats: (signal?: AbortSignal) => getJSON<StatsResponse>('/v1/stats', signal),
  search: (req: SearchRequest, signal?: AbortSignal) =>
    postJSON<SearchResponse>('/v1/search', req, signal),
  entities: (
    q: { kind?: Kind | ''; limit?: number; offset?: number; includeDeleted?: boolean },
    signal?: AbortSignal,
  ) => {
    const p = new URLSearchParams();
    if (q.kind) p.set('kind', q.kind);
    if (q.limit !== undefined) p.set('limit', String(q.limit));
    if (q.offset !== undefined) p.set('offset', String(q.offset));
    if (q.includeDeleted) p.set('include_deleted', 'true');
    const qs = p.toString();
    return getJSON<EntityList>(`/v1/entities${qs ? `?${qs}` : ''}`, signal);
  },
  entity: (id: string, signal?: AbortSignal) => getJSON<Entity>(`/v1/entities/${enc(id)}`, signal),
  history: (id: string, signal?: AbortSignal) =>
    getJSON<HistoryResponse>(`/v1/entities/${enc(id)}/history`, signal),
  similar: (id: string, k: number, signal?: AbortSignal) =>
    getJSON<SimilarResponse>(`/v1/tickets/${enc(id)}/similar?k=${k}`, signal),
  suggestionsFor: (id: string, k: number, signal?: AbortSignal) =>
    getJSON<SuggestResponse>(`/v1/tickets/${enc(id)}/suggestions?k=${k}`, signal),
  suggest: (req: SuggestRequest, signal?: AbortSignal) =>
    postJSON<SuggestResponse>('/v1/suggest', req, signal),
  deadLetters: (limit: number, signal?: AbortSignal) =>
    getJSON<DLQList>(`/v1/dlq?limit=${limit}`, signal),
};
