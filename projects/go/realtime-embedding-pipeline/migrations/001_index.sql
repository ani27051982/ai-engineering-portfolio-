-- The semantic index of the support desk: one row per entity (its latest
-- version, or a tombstone after a delete), its chunks with their embeddings,
-- every applied version, and the dead letters kept for the DLQ browser.
CREATE EXTENSION IF NOT EXISTS vector;

CREATE TABLE entities (
    tenant_id    text        NOT NULL,
    entity_id    text        NOT NULL,
    kind         text        NOT NULL CHECK (kind IN ('ticket', 'article')),
    version      bigint      NOT NULL CHECK (version > 0),
    deleted      boolean     NOT NULL DEFAULT false,
    title        text        NOT NULL DEFAULT '',
    body         text        NOT NULL DEFAULT '',
    product      text        NOT NULL DEFAULT '',
    status       text        NOT NULL DEFAULT '',
    priority     text        NOT NULL DEFAULT '',
    channel      text        NOT NULL DEFAULT '',
    tags         text[]      NOT NULL DEFAULT '{}',
    category     text        NOT NULL DEFAULT '',
    sentiment    text        NOT NULL DEFAULT '',
    summary      text        NOT NULL DEFAULT '',
    enrichment   jsonb       NOT NULL DEFAULT '{}',
    content_hash text        NOT NULL DEFAULT '',
    chunk_count  integer     NOT NULL DEFAULT 0,
    embedder     text        NOT NULL DEFAULT '',
    embedding    vector(384),
    created_at   timestamptz,
    updated_at   timestamptz,
    source_ts    timestamptz NOT NULL,
    indexed_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, entity_id)
);

-- Newest first per kind, for the entity list.
CREATE INDEX entities_list_idx ON entities (tenant_id, kind, updated_at DESC) WHERE NOT deleted;
-- Entity vectors (normalised mean of the chunks) for "similar tickets".
CREATE INDEX entities_embedding_idx ON entities USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);

CREATE TABLE entity_chunks (
    tenant_id  text        NOT NULL,
    entity_id  text        NOT NULL,
    ord        integer     NOT NULL,
    -- copied from the entity so filters apply during the index scan
    kind       text        NOT NULL,
    category   text        NOT NULL DEFAULT '',
    sentiment  text        NOT NULL DEFAULT '',
    updated_at timestamptz,
    content    text        NOT NULL,
    tokens     integer     NOT NULL,
    embedding  vector(384) NOT NULL,
    PRIMARY KEY (tenant_id, entity_id, ord),
    FOREIGN KEY (tenant_id, entity_id) REFERENCES entities (tenant_id, entity_id) ON DELETE CASCADE
);

CREATE INDEX entity_chunks_embedding_idx ON entity_chunks USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);
CREATE INDEX entity_chunks_filter_idx ON entity_chunks (tenant_id, kind, category, sentiment);

CREATE TABLE entity_versions (
    tenant_id    text        NOT NULL,
    entity_id    text        NOT NULL,
    version      bigint      NOT NULL,
    op           char(1)     NOT NULL CHECK (op IN ('c', 'u', 'd')),
    title        text        NOT NULL DEFAULT '',
    status       text        NOT NULL DEFAULT '',
    category     text        NOT NULL DEFAULT '',
    sentiment    text        NOT NULL DEFAULT '',
    summary      text        NOT NULL DEFAULT '',
    content_hash text        NOT NULL DEFAULT '',
    event_id     text        NOT NULL,
    source_ts    timestamptz NOT NULL,
    applied_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, entity_id, version)
);

CREATE TABLE dead_letters (
    id            bigserial   PRIMARY KEY,
    tenant_id     text        NOT NULL DEFAULT '',
    entity_id     text        NOT NULL DEFAULT '',
    topic         text        NOT NULL,
    partition     integer     NOT NULL,
    record_offset bigint      NOT NULL,
    record_key    text        NOT NULL DEFAULT '',
    reason        text        NOT NULL,
    stage         text        NOT NULL,
    error_type    text        NOT NULL,
    error_message text        NOT NULL,
    attempts      integer     NOT NULL,
    payload       text        NOT NULL,
    headers       jsonb       NOT NULL DEFAULT '{}',
    failed_at     timestamptz NOT NULL DEFAULT now(),
    UNIQUE (topic, partition, record_offset)
);

CREATE INDEX dead_letters_tenant_idx ON dead_letters (tenant_id, failed_at DESC);

-- Which embedder built the stored vectors (the service refuses to mix two).
CREATE TABLE index_meta (
    key   text PRIMARY KEY,
    value text NOT NULL
);
