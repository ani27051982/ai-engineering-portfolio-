-- Documents, page text and chunks with their embeddings, keyword index and terms.
-- The runner sets search_path to the configured schema (DB_SCHEMA), then public, so
-- the vector type resolves from the extension in public.

CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;

-- One row: the corpus revision (bumped by every write that changes what retrieval
-- sees) and the embedder that built the stored vectors.
CREATE TABLE corpus_state (
    id        smallint PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    revision  bigint   NOT NULL DEFAULT 0,
    embedder  text
);
INSERT INTO corpus_state (id) VALUES (1);

CREATE TABLE documents (
    id            text        PRIMARY KEY CHECK (id ~ '^[0-9a-f]{16}$'),
    slug          text        NOT NULL,
    title         text        NOT NULL,
    source        text        NOT NULL UNIQUE,       -- one version per file name
    content_type  text        NOT NULL,
    sha256        text        NOT NULL UNIQUE CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    pages         integer     NOT NULL CHECK (pages > 0),
    created_at    timestamptz NOT NULL DEFAULT now(),
    CHECK (id = left(sha256, 16))
);

CREATE TABLE pages (
    doc_id  text    NOT NULL REFERENCES documents (id) ON DELETE CASCADE,
    page    integer NOT NULL CHECK (page > 0),
    text    text    NOT NULL,
    PRIMARY KEY (doc_id, page)
);

CREATE TABLE chunks (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    doc_id      text    NOT NULL,
    page        integer NOT NULL,
    ord         integer NOT NULL CHECK (ord >= 0),
    start_char  integer NOT NULL CHECK (start_char >= 0),
    end_char    integer NOT NULL,
    title       text    NOT NULL,   -- the document title, copied: a generated column sees only its own row
    text        text    NOT NULL,
    -- distinct terms of the project's own tokenizer (stopwords removed, light stemming),
    -- so the support gate's idf is counted in SQL exactly as the in-process BM25 counts it
    terms       text[]  NOT NULL,
    -- the dimension follows the embedder: 1024 for the hashing stand-in; the store
    -- changes the column type when every chunk is re-embedded by another model
    embedding   vector(1024) NOT NULL,
    tsv         tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, title || ' ' || text)) STORED,
    CHECK (end_char > start_char),
    FOREIGN KEY (doc_id, page) REFERENCES pages (doc_id, page) ON DELETE CASCADE
);

CREATE INDEX chunks_doc_id_idx ON chunks (doc_id);
-- approximate nearest neighbours by cosine distance (<=>); pgvector's default build
-- parameters, written out
CREATE INDEX chunks_embedding_hnsw_idx ON chunks
    USING hnsw (embedding vector_cosine_ops) WITH (m = 16, ef_construction = 64);
-- full-text search (@@) and document frequency of a term (terms @> ARRAY[term])
CREATE INDEX chunks_tsv_gin_idx ON chunks USING gin (tsv);
CREATE INDEX chunks_terms_gin_idx ON chunks USING gin (terms);

-- Uploads that a Kafka worker ingests later, content addressed. With Postgres the API
-- and the worker share these rows instead of a shared folder.
CREATE TABLE upload_blobs (
    sha256      text        PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    data        bytea       NOT NULL,
    size_bytes  integer     NOT NULL CHECK (size_bytes = octet_length(data)),
    created_at  timestamptz NOT NULL DEFAULT now()
);

-- Status of uploads in Kafka mode: queued by the API, ingested or failed by the worker.
CREATE TABLE ingest_jobs (
    doc_id          text        PRIMARY KEY,
    sha256          text        NOT NULL,
    source          text        NOT NULL,
    status          text        NOT NULL CHECK (status IN ('queued', 'ingested', 'failed')),
    attempts        integer     NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    error           text,
    correlation_id  text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ingest_jobs_status_idx ON ingest_jobs (status);
