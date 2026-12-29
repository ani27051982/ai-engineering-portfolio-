/**
 * Types of the Java API's JSON (snake_case, as the service writes it).
 *
 * @author Animesh Kumar Dubey
 */

export type Mode = 'hybrid' | 'bm25' | 'dense';

export type RefusalReason =
  | 'PII_DETECTED'
  | 'REQUIRES_PROFESSIONAL_ADVICE'
  | 'OUT_OF_SCOPE'
  | 'NO_EVIDENCE'
  | 'UNSUPPORTED_ANSWER';

/** A chunk's place in one ranker's list; the hit carries null when that ranker did not return it. */
export interface RankScore {
  rank: number;
  score: number;
}

export interface Hit {
  rank: number;
  chunk_id: string;
  doc_id: string;
  version: string;
  section: string;
  heading: string;
  title: string;
  score: number;
  lexical: RankScore | null;
  dense: RankScore | null;
  text: string;
}

export interface Citation {
  doc_id: string;
  version: string;
  section: string;
  chunk_id: string;
  quote: string;
}

export interface SentenceView {
  text: string;
  markers: string[];
  supported: boolean;
  issue: string | null;
  overlap: number;
  supporting_chunk_ids: string[];
}

export interface AskResponse {
  request_id: string;
  answer: string;
  citations: Citation[];
  refused: boolean;
  refusal_reason: RefusalReason | null;
  detail: string | null;
  retrieval: Hit[];
  /** The sentences of the answer; what the citation check removed is only counted. */
  sentences: SentenceView[];
  removed_sentences: number;
  /** False when the service runs without the citation check: then unsupported sentences are shown. */
  citation_check: boolean;
  /** Set when the sections were not ranked the configured way (the embedding service failed). */
  ranking_note: string | null;
  as_of: string;
  mode: Mode;
  generator: string;
  generator_stand_in: boolean;
  corpus_version: string;
  cached: boolean;
  latency_ms: number;
}

export interface SearchResponse {
  query: string;
  mode: Mode;
  k: number;
  as_of: string;
  index: string;
  embedder: string;
  embedder_stand_in: boolean;
  ranking_note: string | null;
  hits: Hit[];
}

export interface ChunkView {
  chunk_id: string;
  doc_id: string;
  version: string;
  section: string;
  heading: string;
  title: string;
  effective_date: string;
  text: string;
}

export type RetrievalMetrics = Record<string, number>;

export interface QuestionOutcome {
  id: string;
  question: string;
  answerable: boolean;
  refused: boolean;
  refusal_reason: RefusalReason | null;
  expected_refusal: RefusalReason | null;
  correct: boolean;
  expected_chunk_ids: string[];
  retrieved_chunk_ids: string[];
  cited_chunk_ids: string[];
  key_facts_found: string | null;
  sentences_pre: number;
  unsupported_pre: number;
  sentences_final: number;
  unsupported_final: number;
  answer: string;
}

export interface EvalReport {
  implementation: string;
  config: {
    name: string;
    ask_mode: Mode;
    generator: string;
    citation_check: boolean;
    embedder: string;
    k: number;
  } & Record<string, unknown>;
  corpus_version: string;
  counts: Record<string, number>;
  retrieval: Record<Mode, RetrievalMetrics>;
  answer: Record<string, number>;
  latency_ms: { p50: number; p95: number };
  per_question: QuestionOutcome[];
}
