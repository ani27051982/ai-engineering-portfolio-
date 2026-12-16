import type { Mode } from '../api/types';

export const MODE_HELP: Record<Mode, string> = {
  bm25: 'keyword ranking (BM25)',
  vector: 'embedding similarity',
  hybrid: 'BM25 and vectors fused by reciprocal rank',
  pg: 'Postgres full text and pgvector, fused',
  'pg-fts': 'Postgres full-text search only',
  'pg-vector': 'pgvector similarity only',
};
