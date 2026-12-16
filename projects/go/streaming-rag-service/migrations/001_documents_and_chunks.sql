-- Documents, chunks with a pgvector embedding and a full-text tsvector, and the
-- per tenant corpus revision. Every table is keyed by tenant_id first, so every
-- query is tenant scoped and indexes stay tenant local.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE tenants (
    tenant_id  text PRIMARY KEY,
    revision   bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE documents (
    tenant_id    text NOT NULL,
    doc_id       text NOT NULL,
    title        text NOT NULL,
    source       text NOT NULL DEFAULT '',
    body         text NOT NULL,
    content_hash text NOT NULL,
    metadata     jsonb NOT NULL DEFAULT '{}'::jsonb,
    status       text NOT NULL CHECK (status IN ('queued', 'indexed', 'failed')),
    error        text,
    chunk_count  integer NOT NULL DEFAULT 0,
    embedder     text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    indexed_at   timestamptz,
    PRIMARY KEY (tenant_id, doc_id)
);

CREATE INDEX documents_status_idx ON documents (tenant_id, status);

CREATE TABLE chunks (
    tenant_id      text NOT NULL,
    doc_id         text NOT NULL,
    ord            integer NOT NULL,
    title          text NOT NULL,
    heading_path   text[] NOT NULL DEFAULT '{}',
    heading        text NOT NULL DEFAULT '',
    content        text NOT NULL,
    start_offset   integer NOT NULL,
    end_offset     integer NOT NULL,
    token_estimate integer NOT NULL,
    metadata       jsonb NOT NULL DEFAULT '{}'::jsonb,
    -- distinct terms of the service's own tokenizer, for the support gate's idf
    terms          text[] NOT NULL DEFAULT '{}',
    -- 384 is the hashing stand-in's size; EnsureEmbedder retypes the column for
    -- another embedder while the table is empty.
    embedding      vector(384) NOT NULL,
    tsv            tsvector GENERATED ALWAYS AS (
                       setweight(to_tsvector('english', title || ' ' || heading), 'A') ||
                       setweight(to_tsvector('english', content), 'B')
                   ) STORED,
    PRIMARY KEY (tenant_id, doc_id, ord),
    FOREIGN KEY (tenant_id, doc_id) REFERENCES documents (tenant_id, doc_id) ON DELETE CASCADE
);

CREATE INDEX chunks_embedding_hnsw_idx ON chunks USING hnsw (embedding vector_cosine_ops)
    WITH (m = 16, ef_construction = 64);
CREATE INDEX chunks_tsv_idx ON chunks USING gin (tsv);
CREATE INDEX chunks_terms_idx ON chunks USING gin (terms);
CREATE INDEX chunks_metadata_idx ON chunks USING gin (metadata jsonb_path_ops);

-- One row per key: which embedder built the stored vectors.
CREATE TABLE index_meta (
    key   text PRIMARY KEY,
    value text NOT NULL
);
