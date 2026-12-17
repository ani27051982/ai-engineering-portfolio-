// Author: Animesh Kumar Dubey

// Response shapes of the Rust API (src/api.rs, src/engine.rs, src/index/*). Kept by hand in
// step with the serde structs.

export type Metric = 'cosine' | 'dot' | 'l2';
export type Json = string | number | boolean | null | Json[] | { [key: string]: Json };
export type Metadata = Record<string, Json>;

export interface Readiness {
  status: 'ready' | 'not_ready';
  store: { kind: string; ok: boolean; error: string | null };
  redis: { ok: boolean; error: string | null } | null;
  events: string;
  collections: number;
}

export interface HnswParams {
  m: number;
  ef_construction: number;
  ef_search: number;
  seed: number;
}

export interface CollectionInfo {
  name: string;
  dimension: number;
  metric: Metric;
  hnsw: HnswParams;
  embedder: string | null;
  version: number;
  documents: number;
  vectors: number;
  tombstones: number;
  max_level: number;
  memory_bytes: number;
  created_at: string;
}

export interface CreateCollection {
  name: string;
  dimension?: number;
  metric?: Metric;
  m?: number;
  ef_construction?: number;
  ef_search?: number;
}

export interface TextDocument {
  id: string;
  text: string;
  title?: string;
  metadata?: Metadata;
}

export interface VectorRecord {
  id: string;
  vector: number[];
  metadata?: Metadata;
  text?: string;
  title?: string;
}

export interface WriteResponse {
  collection: string;
  version: number;
  upserted: string[];
  unchanged: string[];
  deleted: string[];
  chunks: number;
}

/** Externally tagged boolean expression over metadata (src/index/filter.rs). */
export type Filter =
  | { eq: { key: string; value: Json } }
  | { in: { key: string; values: Json[] } }
  | { range: { key: string; gte?: number; gt?: number; lte?: number; lt?: number } }
  | { exists: { key: string } }
  | { and: Filter[] }
  | { or: Filter[] }
  | { not: Filter };

export interface SearchQuery {
  vector?: number[];
  text?: string;
  k?: number;
  ef?: number;
  filter?: Filter;
  include_text?: boolean;
}

export interface SearchHit {
  id: string;
  chunk: number;
  score: number;
  distance: number;
  title?: string;
  heading?: string;
  text?: string;
  metadata: Metadata;
}

export interface SearchStats {
  /** "hnsw", or "brute_force" when the filter is very selective. */
  strategy: string;
  ef: number;
  distance_computations: number;
  selectivity: number;
  index_micros: number;
}

export interface SearchResponse {
  collection: string;
  version: number;
  hits: SearchHit[];
  stats: SearchStats;
  cached: boolean;
}

export interface AskRequest {
  question: string;
  k?: number;
  filter?: Filter;
  min_support?: number;
  ef?: number;
}

export interface SourceRef {
  n: number;
  id: string;
  chunk: number;
  title: string | null;
  heading: string | null;
  score: number;
  text: string;
}

export interface Citation {
  n: number;
  id: string;
  chunk: number;
  title: string | null;
  heading: string | null;
  snippet: string;
}

export interface CheckedSentence {
  text: string;
  citations: number[];
  valid: boolean;
  issue?: string;
}

export interface AskResponse {
  question: string;
  answer: string;
  refused: boolean;
  reason: string | null;
  support: number;
  min_support: number;
  generator: string;
  citations: Citation[];
  sources: SourceRef[];
  sentences: CheckedSentence[];
  dropped_sentences: number;
  version: number;
  cached: boolean;
}

export interface RetrievalEvent {
  sources: SourceRef[];
  support: number;
  min_support: number;
  version: number;
}

export interface SentenceEvent {
  text: string;
  citations: number[];
}

export type AskEvent =
  | { type: 'retrieval'; data: RetrievalEvent }
  | { type: 'sentence'; data: SentenceEvent }
  | { type: 'done'; data: AskResponse }
  | { type: 'error'; data: unknown };
