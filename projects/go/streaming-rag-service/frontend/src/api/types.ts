// Author: Animesh Kumar Dubey

// Response shapes of the Go API (internal/api, internal/rag, internal/domain). Kept by hand
// in step with the Go structs' JSON tags.

export type RetrievalMode = 'hybrid' | 'keyword' | 'vector';

export interface Readiness {
  /** degraded: an optional dependency (redis, kafka) is down, questions are still answered. */
  status: 'ready' | 'degraded' | 'not ready';
  checks: Record<string, string>;
  info: {
    store?: string;
    embedder?: string;
    generator?: string;
    ingest_mode?: string;
    limiter?: string;
    retrieval?: string;
    cache?: string;
    rewriter?: string;
  };
}

export interface Stats {
  documents: number;
  chunks: number;
  by_status: Record<string, number>;
  revision: number;
}

export type DocumentStatus = 'queued' | 'indexed' | 'failed';

export interface DocumentRecord {
  tenant_id: string;
  id: string;
  title: string;
  source?: string;
  body?: string;
  content_hash: string;
  metadata?: Record<string, string>;
  status: DocumentStatus;
  error?: string;
  chunk_count: number;
  embedder?: string;
  created_at: string;
  updated_at: string;
  indexed_at?: string;
}

export interface DocumentInput {
  id: string;
  title: string;
  text: string;
  source?: string;
  metadata?: Record<string, string>;
}

export interface SubmitResult {
  document: DocumentRecord;
  outcome: 'created' | 'updated' | 'unchanged';
  queued: boolean;
  // IndexOutcome has no JSON tags in Go, so its fields keep their Go names.
  indexed?: { Revision: number; Chunks: number; Embedder: string; AlreadyIndexed: boolean };
  event?: { topic: string; partition: number; offset: number };
}

export interface Filter {
  metadata?: Record<string, string>;
  doc_ids?: string[];
}

export interface Signal {
  rank: number;
  score: number;
}

export interface SourceView {
  n?: number;
  doc_id: string;
  chunk_id: string;
  title: string;
  heading: string;
  start: number;
  end: number;
  score: number;
  keyword?: Signal;
  vector?: Signal;
  untrusted?: boolean;
  snippet: string;
}

export interface SearchRequest {
  query: string;
  k?: number;
  mode?: RetrievalMode;
  mmr?: boolean;
  filter?: Filter;
}

export interface SearchResponse {
  query: string;
  mode: RetrievalMode;
  mmr: boolean;
  revision: number;
  results: SourceView[];
  timings_us: Record<string, number>;
}

export interface AskRequest {
  question: string;
  k?: number;
  mode?: RetrievalMode;
  mmr?: boolean;
  filter?: Filter;
  rewrite?: boolean;
  no_cache?: boolean;
}

export interface Citation {
  n: number;
  doc_id: string;
  chunk_id: string;
  title: string;
  heading: string;
  start: number;
  end: number;
  snippet: string;
}

export interface CheckedSentence {
  text: string;
  citations: number[] | null;
  valid: boolean;
  issue?: string;
}

export interface Usage {
  input_tokens: number;
  output_tokens: number;
  estimated: boolean;
}

export interface RetrievalEvent {
  question: string;
  retrieval_query: string;
  mode: RetrievalMode;
  revision: number;
  cached: boolean;
  support: number;
  sources: SourceView[] | null;
}

export interface TokenEvent {
  text: string;
}

export interface CitationsEvent {
  answer: string;
  citations: Citation[] | null;
  dropped_sentences: CheckedSentence[] | null;
}

export interface DoneEvent {
  refused: boolean;
  /** Why the question was refused or, with refused false, why the answer is incomplete. */
  reason?: string;
  cached: boolean;
  cache_similarity?: number;
  generator: string;
  usage: Usage;
  timings_us: Record<string, number> | null;
}

export interface StreamErrorEvent {
  error: string;
  request_id?: string;
}

export type AskEvent =
  | { type: 'retrieval'; data: RetrievalEvent }
  | { type: 'token'; data: TokenEvent }
  | { type: 'citations'; data: CitationsEvent }
  | { type: 'done'; data: DoneEvent }
  | { type: 'error'; data: StreamErrorEvent };
