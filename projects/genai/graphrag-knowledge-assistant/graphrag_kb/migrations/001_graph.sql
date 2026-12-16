-- Documents, chunks and the validated extraction of every chunk.
CREATE TABLE documents (
    doc_id        text PRIMARY KEY,
    title         text NOT NULL,
    doc_type      text NOT NULL,
    entity        text,
    content       text NOT NULL,
    content_hash  char(64) NOT NULL,
    indexed_hash  char(64),
    source        text NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE chunks (
    chunk_id   text PRIMARY KEY,
    doc_id     text NOT NULL REFERENCES documents (doc_id) ON DELETE CASCADE,
    ordinal    integer NOT NULL,
    section    text NOT NULL,
    text       text NOT NULL,
    tokens     integer NOT NULL,
    embedding  vector(${EMBEDDING_DIM}),
    UNIQUE (doc_id, ordinal)
);
CREATE INDEX chunks_embedding_hnsw ON chunks USING hnsw (embedding vector_cosine_ops);

CREATE TABLE chunk_extractions (
    chunk_id           text PRIMARY KEY REFERENCES chunks (chunk_id) ON DELETE CASCADE,
    doc_id             text NOT NULL,
    extractor          text NOT NULL,
    prompt_version     text NOT NULL,
    output             jsonb NOT NULL,
    prompt_tokens      integer NOT NULL DEFAULT 0,
    completion_tokens  integer NOT NULL DEFAULT 0,
    status             text NOT NULL CHECK (status IN ('ok', 'skipped')),
    error              text
);

-- The resolved graph, replaced as a whole on every rebuild (one transaction).
CREATE TABLE entities (
    entity_id    text PRIMARY KEY,
    name         text NOT NULL,
    type         text NOT NULL,
    description  text NOT NULL,
    aliases      text[] NOT NULL DEFAULT '{}',
    degree       integer NOT NULL DEFAULT 0,
    embedding    vector(${EMBEDDING_DIM})
);
CREATE INDEX entities_embedding_hnsw ON entities USING hnsw (embedding vector_cosine_ops);
CREATE INDEX entities_type ON entities (type);

CREATE TABLE relations (
    relation_id  text PRIMARY KEY,
    source_id    text NOT NULL REFERENCES entities (entity_id) ON DELETE CASCADE,
    target_id    text NOT NULL REFERENCES entities (entity_id) ON DELETE CASCADE,
    type         text NOT NULL,
    description  text NOT NULL,
    weight       double precision NOT NULL,
    chunk_ids    text[] NOT NULL DEFAULT '{}'
);
-- The recursive path query walks edges from either end.
CREATE INDEX relations_source ON relations (source_id);
CREATE INDEX relations_target ON relations (target_id);

CREATE TABLE entity_mentions (
    ordinal    integer NOT NULL,
    entity_id  text NOT NULL REFERENCES entities (entity_id) ON DELETE CASCADE,
    chunk_id   text NOT NULL,
    doc_id     text NOT NULL,
    PRIMARY KEY (entity_id, ordinal)
);
CREATE INDEX entity_mentions_chunk ON entity_mentions (chunk_id);

CREATE TABLE claims (
    claim_id     text PRIMARY KEY,
    ordinal      integer NOT NULL,
    entity_id    text NOT NULL REFERENCES entities (entity_id) ON DELETE CASCADE,
    type         text NOT NULL,
    description  text NOT NULL,
    chunk_id     text NOT NULL,
    doc_id       text NOT NULL
);
CREATE INDEX claims_entity ON claims (entity_id);

-- Hierarchical communities and their reports, replaced together.
CREATE TABLE communities (
    community_id     text PRIMARY KEY,
    ordinal          integer NOT NULL,
    level            integer NOT NULL,
    parent_id        text,
    membership_hash  text NOT NULL
);
CREATE INDEX communities_level ON communities (level);

CREATE TABLE community_members (
    community_id  text NOT NULL REFERENCES communities (community_id) ON DELETE CASCADE,
    position      integer NOT NULL,
    entity_id     text NOT NULL,
    PRIMARY KEY (community_id, position)
);
CREATE INDEX community_members_entity ON community_members (entity_id);

CREATE TABLE community_reports (
    community_id  text PRIMARY KEY REFERENCES communities (community_id) ON DELETE CASCADE,
    level         integer NOT NULL,
    title         text NOT NULL,
    summary       text NOT NULL,
    rating        double precision NOT NULL,
    findings      jsonb NOT NULL,
    generator     text NOT NULL,
    input_hash    text NOT NULL,
    embedding     vector(${EMBEDDING_DIM})
);
CREATE INDEX community_reports_input_hash ON community_reports (input_hash);

-- One row per index run, with model token and cost accounting.
CREATE TABLE extraction_runs (
    run_id             text PRIMARY KEY,
    seq                bigserial NOT NULL,
    mode               text NOT NULL,
    extractor          text NOT NULL,
    prompt_version     text NOT NULL,
    docs_seen          integer NOT NULL DEFAULT 0,
    docs_extracted     integer NOT NULL DEFAULT 0,
    chunks_extracted   integer NOT NULL DEFAULT 0,
    chunks_skipped     integer NOT NULL DEFAULT 0,
    llm_calls          integer NOT NULL DEFAULT 0,
    prompt_tokens      bigint NOT NULL DEFAULT 0,
    completion_tokens  bigint NOT NULL DEFAULT 0,
    cost_usd           numeric(14, 6) NOT NULL DEFAULT 0,
    reports_generated  integer NOT NULL DEFAULT 0,
    reports_reused     integer NOT NULL DEFAULT 0,
    started_at         text NOT NULL,
    finished_at        text NOT NULL DEFAULT '',
    status             text NOT NULL,
    graph_revision     bigint NOT NULL DEFAULT 0
);
CREATE INDEX extraction_runs_seq ON extraction_runs (seq DESC);

-- Revisions: every graph or community write bumps ``revision``; ``graph_revision`` is
-- the revision of the last graph rebuild and ``community_revision`` the graph revision
-- the stored communities were computed from. Answer cache keys include the revision.
CREATE TABLE graph_meta (
    id                  boolean PRIMARY KEY DEFAULT true CHECK (id),
    revision            bigint NOT NULL DEFAULT 0,
    graph_revision      bigint NOT NULL DEFAULT 0,
    community_revision  bigint NOT NULL DEFAULT 0,
    stats               jsonb NOT NULL DEFAULT '{"n_chunks": 0, "df": {}}'
);
INSERT INTO graph_meta (id) VALUES (true);
