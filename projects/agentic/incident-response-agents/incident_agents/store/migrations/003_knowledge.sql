-- Runbook chunks and episodic incident memory with pgvector embeddings (HNSW, cosine) and a
-- generated tsvector (GIN) for the keyword side of hybrid search.
CREATE EXTENSION IF NOT EXISTS vector SCHEMA public;

CREATE TABLE runbook_chunks (
  chunk_id    text PRIMARY KEY,
  runbook_id  text NOT NULL,
  title       text NOT NULL,
  section     text NOT NULL,
  fault_type  text,
  body        text NOT NULL,
  embedder    text NOT NULL,
  embedding   public.vector(384) NOT NULL,
  tsv         tsvector GENERATED ALWAYS AS (
                to_tsvector('english', title || ' ' || body)) STORED,
  indexed_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX runbook_chunks_embedding_hnsw ON runbook_chunks
  USING hnsw (embedding public.vector_cosine_ops);
CREATE INDEX runbook_chunks_tsv_gin ON runbook_chunks USING gin (tsv);

CREATE TABLE incident_memory (
  incident_id  text PRIMARY KEY,
  title        text NOT NULL,
  service      text,
  fault_type   text,
  root_cause   text NOT NULL,
  resolution   text NOT NULL,
  body         text NOT NULL,
  source       text NOT NULL CHECK (source IN ('history', 'resolved_run')),
  embedder     text NOT NULL,
  embedding    public.vector(384) NOT NULL,
  tsv          tsvector GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || body)) STORED,
  created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX incident_memory_embedding_hnsw ON incident_memory
  USING hnsw (embedding public.vector_cosine_ops);
CREATE INDEX incident_memory_tsv_gin ON incident_memory USING gin (tsv);
