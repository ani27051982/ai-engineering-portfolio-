// Author: Animesh Kumar Dubey

// Types of the embedpipe query API (internal/api, internal/query, internal/stats,
// internal/domain in the Go module). Field names match the JSON the server writes.

export type Kind = 'ticket' | 'article';
export type Sentiment = 'negative' | 'neutral' | 'positive';

export const CATEGORIES = [
  'billing',
  'authentication',
  'integrations',
  'performance',
  'data',
  'notifications',
  'account',
  'other',
] as const;
export const SENTIMENTS: readonly Sentiment[] = ['negative', 'neutral', 'positive'];

export interface Readiness {
  ready: boolean;
  checks: Record<string, string>;
}

/** Latency summary of a mergeable histogram, in milliseconds. */
export interface LatencySummary {
  count: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  mean_ms: number;
  max_ms: number;
}

export interface SeriesPoint {
  /** unix seconds */
  t: number;
  count: number;
}

/** stats.Aggregate: every pipeline instance that reported in the last 30 s, merged. */
export interface PipelineStats {
  instances: number;
  at: string;
  counters: Record<string, number>;
  lag: LatencySummary;
  stages: Record<string, LatencySummary>;
  throughput: { last_10s: number; last_60s: number; since_start: number };
  series: SeriesPoint[];
  in_flight: number;
  enrichment_failure_rate: number;
  embed_cache_hit_rate: number;
}

export interface IndexStats {
  tickets: number;
  articles: number;
  deleted: number;
  chunks: number;
  versions: number;
  dead_letters: number;
}

export interface ServerInfo {
  version: string;
  store: string;
  embedding_cache: string;
  /** redis, local or none */
  stats_source: string;
  embedder: string;
  enrichment_model: string;
  answer_model: string;
  embedder_stand_in: boolean;
  enrichment_stand_in: boolean;
  answer_stand_in: boolean;
}

export interface StatsResponse {
  pipeline: PipelineStats;
  index: IndexStats;
  info: ServerInfo;
}

export interface Entity {
  tenant_id: string;
  entity_id: string;
  kind: Kind;
  version: number;
  deleted: boolean;
  title: string;
  body: string;
  product?: string;
  status?: string;
  priority?: string;
  channel?: string;
  tags?: string[];
  category?: string;
  sentiment?: string;
  summary?: string;
  /** llm, standin, fallback or none */
  enrichment_source?: string;
  enrichment_model?: string;
  /** counts of redacted PII by type */
  pii?: Record<string, number>;
  content_hash?: string;
  chunk_count: number;
  embedder?: string;
  created_at: string;
  updated_at: string;
  source_time: string;
  indexed_at: string;
}

export interface EntityList {
  entities: Entity[];
  total: number;
  limit: number;
  offset: number;
}

export interface Hit {
  entity_id: string;
  kind: Kind;
  title: string;
  category?: string;
  sentiment?: string;
  status?: string;
  summary?: string;
  version: number;
  updated_at: string;
  score: number;
  chunk_ord: number;
  snippet: string;
}

export interface SearchFilter {
  kinds?: Kind[];
  category?: string;
  sentiment?: string;
  /** RFC 3339; entity updated_at >= from */
  from?: string;
  /** RFC 3339; entity updated_at < to */
  to?: string;
}

export interface SearchRequest {
  query: string;
  filter: SearchFilter;
  k: number;
}

export interface SearchResponse {
  query: string;
  hits: Hit[];
  embedder: string;
  took_ms: number;
}

export interface SimilarResponse {
  entity_id: string;
  hits: Hit[];
  took_ms: number;
}

export interface Citation {
  n: number;
  entity_id: string;
  title: string;
}

export interface Answer {
  text: string;
  citations: Citation[];
  answerer: string;
  stand_in: boolean;
  fallback?: boolean;
  error?: string;
}

export interface SuggestResponse {
  entity_id?: string;
  articles: Hit[];
  answer: Answer;
  took_ms: number;
}

export interface SuggestRequest {
  title: string;
  body: string;
  k: number;
}

export interface VersionRecord {
  version: number;
  /** c, u or d */
  op: string;
  title?: string;
  status?: string;
  category?: string;
  sentiment?: string;
  summary?: string;
  content_hash?: string;
  event_id: string;
  source_time: string;
  applied_at: string;
  lag_ms: number;
}

export interface HistoryResponse {
  entity_id: string;
  versions: VersionRecord[];
}

export interface DeadLetter {
  id: number;
  tenant_id?: string;
  entity_id?: string;
  topic: string;
  partition: number;
  offset: number;
  key: string;
  reason: string;
  stage: string;
  error_type: string;
  error_message: string;
  attempts: number;
  payload: string;
  headers: Record<string, string>;
  failed_at: string;
}

export interface DLQList {
  dead_letters: DeadLetter[];
  includes_unattributed: boolean;
}
