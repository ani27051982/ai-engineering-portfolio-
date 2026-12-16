-- Collections, documents and chunks. Postgres is the system of record; the HNSW graph in
-- each engine process is rebuilt from these rows (or loaded from index_snapshots).

CREATE TABLE collections (
    id                   BIGSERIAL PRIMARY KEY,
    name                 TEXT        NOT NULL UNIQUE CHECK (name ~ '^[a-z0-9][a-z0-9_-]{0,62}$'),
    dimension            INTEGER     NOT NULL CHECK (dimension BETWEEN 1 AND 8192),
    metric               TEXT        NOT NULL CHECK (metric IN ('cosine', 'dot', 'l2')),
    hnsw_m               INTEGER     NOT NULL,
    hnsw_ef_construction INTEGER     NOT NULL,
    hnsw_ef_search       INTEGER     NOT NULL,
    hnsw_seed            BIGINT      NOT NULL,
    embedder             TEXT,
    -- bumped by one in the same transaction as every write; caches and replicas key on it
    version              BIGINT      NOT NULL DEFAULT 0,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE documents (
    collection_id  BIGINT      NOT NULL REFERENCES collections (id) ON DELETE CASCADE,
    doc_id         TEXT        NOT NULL,
    title          TEXT,
    body           TEXT,
    metadata       JSONB       NOT NULL DEFAULT '{}'::jsonb,
    -- SHA-256 of the canonical write (text or vector plus metadata): an unchanged
    -- redelivery is detected and skipped without re-embedding
    content_sha256 TEXT        NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (collection_id, doc_id)
);

-- `vector` without a type modifier, so collections of different dimensions share the
-- table. Exact pgvector search over it is a sequential scan per collection, which is
-- the baseline the in-memory HNSW index is compared with.
CREATE TABLE chunks (
    collection_id BIGINT  NOT NULL,
    doc_id        TEXT    NOT NULL,
    chunk_index   INTEGER NOT NULL CHECK (chunk_index >= 0),
    heading       TEXT,
    text          TEXT,
    embedding     vector  NOT NULL,
    PRIMARY KEY (collection_id, doc_id, chunk_index),
    FOREIGN KEY (collection_id, doc_id) REFERENCES documents (collection_id, doc_id) ON DELETE CASCADE
);

-- The latest serialised HNSW graph per collection; loaded on startup when its version
-- equals the collection's version, otherwise the graph is rebuilt from chunks.
CREATE TABLE index_snapshots (
    collection_id  BIGINT      PRIMARY KEY REFERENCES collections (id) ON DELETE CASCADE,
    version        BIGINT      NOT NULL,
    format_version INTEGER     NOT NULL,
    node_count     INTEGER     NOT NULL,
    live_count     INTEGER     NOT NULL,
    size_bytes     INTEGER     NOT NULL,
    data           BYTEA       NOT NULL,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
