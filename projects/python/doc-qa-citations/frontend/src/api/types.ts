// Author: Animesh Kumar Dubey

// Shapes of the doc-qa-citations FastAPI responses (docqa/api.py, docqa/service.py,
// docqa/store.py), limited to the fields this UI reads.

export type Mode = 'bm25' | 'vector' | 'hybrid' | 'pg' | 'pg-fts' | 'pg-vector';
export const ALL_MODES: Mode[] = ['bm25', 'vector', 'hybrid', 'pg', 'pg-fts', 'pg-vector'];

export interface Health {
  status: string;
  documents: number;
  chunks: number;
  store: string;
  ask_mode: string;
  embedder: string;
  generator: string;
  /** Retrieval modes this deployment accepts (the pg ones need PostgreSQL). */
  modes?: Mode[];
  ingest_mode: 'sync' | 'kafka';
  ingest_jobs?: Record<string, number>;
  cache: null | {
    redis: boolean;
    upload_rate_limit: string;
    [key: string]: unknown;
  };
  events: Record<string, unknown>;
}

/** An ingested document (GET /documents, status "ingested"). */
export interface DocumentRow {
  id: string;
  slug: string;
  title: string;
  source: string;
  content_type: string;
  sha256: string;
  pages: number;
  chunks: number;
  created_at: string;
  status: 'ingested';
}

/** A Kafka-mode upload without a stored document: queued, failed, or replaced by a newer
 * version of the same file since it was ingested. */
export interface IngestJob {
  id: string;
  sha256: string;
  source: string;
  status: 'queued' | 'ingested' | 'failed' | 'replaced';
  attempts: number;
  error: string | null;
  correlation_id: string | null;
  created_at: string;
  updated_at: string;
  event?: { topic: string; partition: number; offset: number };
}

export type DocumentEntry = DocumentRow | IngestJob;

export function isJob(entry: DocumentEntry): entry is IngestJob {
  return !('chunks' in entry);
}

/** 201 from a synchronous upload (or 200 when the same bytes were already ingested). */
export interface IngestResult extends Omit<DocumentRow, 'status'> {
  created: boolean;
  replaced?: string | null;
  status?: 'ingested';
}

export type UploadResult =
  { kind: 'ingested'; result: IngestResult } | { kind: 'queued'; job: IngestJob };

export interface Citation {
  n: number;
  doc_id: string;
  title: string;
  page: number;
  chunk_id: number;
  snippet: string;
}

export interface RankScore {
  rank: number;
  score: number;
}

export interface Source {
  n: number;
  chunk_id: number;
  doc_id: string;
  title: string;
  page: number;
  start: number;
  end: number;
  score: number;
  bm25?: RankScore | null;
  vector?: RankScore | null;
  fts?: RankScore | null;
}

export interface Sentence {
  text: string;
  citations: number[];
  valid: boolean;
  issue: string | null;
}

export interface Answer {
  question: string;
  answer: string;
  refused: boolean;
  reason: string | null;
  support: number;
  generator: string;
  mode: string;
  sentences: Sentence[];
  dropped_sentences: Sentence[];
  citations: Citation[];
  sources: Source[];
}

/** /ask plus the response headers the UI shows. */
export interface AskResponse {
  answer: Answer;
  requestId: string | null;
  cache: string | null;
}

export interface SearchHit extends Omit<Source, 'n'> {
  text: string;
}

export interface SearchResponse {
  query: string;
  mode: Mode;
  results: SearchHit[];
}
