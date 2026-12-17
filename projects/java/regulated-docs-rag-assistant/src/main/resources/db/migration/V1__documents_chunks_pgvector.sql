-- Controlled documents and their chunks: the system of record for the corpus. Superseded versions stay
-- (an as_of date can query history). pgvector HNSW for dense search, a tsvector GIN index for lexical search.
-- Author: Animesh Kumar Dubey
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE documents (
    doc_id          TEXT        NOT NULL,
    version         TEXT        NOT NULL,
    title           TEXT        NOT NULL,
    effective_date  DATE        NOT NULL,
    owner           TEXT        NOT NULL,
    supersedes      TEXT,
    source_file     TEXT        NOT NULL,
    sha256          TEXT        NOT NULL,
    -- The markdown as ingested, so the service can rebuild its index from Postgres alone.
    source_text     TEXT        NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (doc_id, version)
);

CREATE TABLE chunks (
    chunk_id        TEXT        PRIMARY KEY,
    doc_id          TEXT        NOT NULL,
    version         TEXT        NOT NULL,
    section         TEXT        NOT NULL,
    n               INT         NOT NULL,
    title           TEXT        NOT NULL,
    heading         TEXT        NOT NULL,
    body            TEXT        NOT NULL,
    effective_date  DATE        NOT NULL,
    embedding       vector(384) NOT NULL,
    -- Same index text as the in-memory retrievers: title, section number, heading and body.
    tsv             tsvector GENERATED ALWAYS AS
                        (to_tsvector('english', title || ' ' || section || ' ' || heading || ' ' || body)) STORED,
    FOREIGN KEY (doc_id, version) REFERENCES documents (doc_id, version) ON DELETE CASCADE
);

CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);
CREATE INDEX chunks_tsv_gin ON chunks USING gin (tsv);
CREATE INDEX chunks_doc_version ON chunks (doc_id, version);
