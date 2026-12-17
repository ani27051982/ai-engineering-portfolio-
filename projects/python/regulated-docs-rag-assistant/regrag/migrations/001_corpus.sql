-- Corpus: document versions, their section-aware chunks with the stand-in (or model) embedding
-- behind an HNSW index, and the tokenizer's terms behind a GIN full-text index.
-- The runner sets search_path to DB_SCHEMA, then public, so the vector type resolves from the
-- extension in public.
-- Author: Animesh Kumar Dubey

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;

-- one row: which embedder built the stored vectors
CREATE TABLE corpus_state (
    id          smallint    PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    embedder    text,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
INSERT INTO corpus_state (id) VALUES (1);

CREATE TABLE documents (
    doc_key         text        PRIMARY KEY,               -- doc_id:version
    doc_id          text        NOT NULL CHECK (doc_id ~ '^[a-z0-9][a-z0-9-]{1,79}$'),
    version         text        NOT NULL CHECK (version ~ '^\d+(\.\d+){0,2}$'),
    title           text        NOT NULL,
    effective_date  date        NOT NULL,
    owner           text        NOT NULL,
    supersedes      text,
    source          text        NOT NULL,
    sha256          text        NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    body            text        NOT NULL,                  -- the Markdown as uploaded, re-parsed on load
    ingested_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (doc_id, version),
    CHECK (doc_key = doc_id || ':' || version)
);

CREATE TABLE chunks (
    chunk_id        text        PRIMARY KEY,               -- doc_id:version:section:n
    doc_key         text        NOT NULL REFERENCES documents (doc_key) ON DELETE CASCADE,
    doc_id          text        NOT NULL,
    version         text        NOT NULL,
    section         text        NOT NULL,
    n               integer     NOT NULL CHECK (n > 0),
    heading         text        NOT NULL,
    text            text        NOT NULL,
    effective_date  date        NOT NULL,
    -- the project's own tokens (lower case, stopwords dropped, plurals stripped), so Postgres
    -- full-text search sees exactly the terms the in-process BM25 sees
    terms           text        NOT NULL,
    tsv             tsvector    GENERATED ALWAYS AS (to_tsvector('simple', terms)) STORED,
    embedding       vector(384) NOT NULL
);

CREATE INDEX chunks_doc_key_idx ON chunks (doc_key);
CREATE INDEX chunks_tsv_idx ON chunks USING gin (tsv);
CREATE INDEX chunks_embedding_hnsw_idx ON chunks USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
