-- Application tables (the warehouse itself lives in its own schema, loaded by
-- `python -m sqlagent load-warehouse`). ${EMBEDDING_DIM} is replaced by the runner.
CREATE EXTENSION IF NOT EXISTS vector;

-- one row per warehouse load; the newest data_version keys the result cache
CREATE TABLE warehouse_loads (
    load_id          bigserial PRIMARY KEY,
    data_version     text NOT NULL,
    warehouse_schema text NOT NULL,
    seed             integer NOT NULL,
    scale            double precision NOT NULL,
    row_counts       jsonb NOT NULL,
    loaded_at        timestamptz NOT NULL DEFAULT now()
);

-- schema RAG documents: tables, columns, metrics, business definitions, verified examples
CREATE TABLE schema_docs (
    doc_id      text PRIMARY KEY,
    kind        text NOT NULL CHECK (kind IN ('table', 'column', 'metric', 'definition', 'example')),
    title       text NOT NULL,
    content     text NOT NULL,
    tables      text[] NOT NULL DEFAULT '{}',
    payload     jsonb NOT NULL DEFAULT '{}'::jsonb,
    embedding   vector(${EMBEDDING_DIM}) NOT NULL,
    embedder    text NOT NULL,
    tsv         tsvector GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || content)) STORED,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX schema_docs_embedding_idx ON schema_docs USING hnsw (embedding vector_cosine_ops);
CREATE INDEX schema_docs_tsv_idx ON schema_docs USING gin (tsv);
CREATE INDEX schema_docs_kind_idx ON schema_docs (kind);

-- audit log, written by the audit worker from sql.query.executed (or by the API without Kafka)
CREATE TABLE query_log (
    event_id      text PRIMARY KEY,
    query_id      text NOT NULL UNIQUE,
    user_id       text NOT NULL,
    tenant        text,
    question      text NOT NULL,
    status        text NOT NULL,
    sql           text,
    executed_sql  text,
    tables        text[] NOT NULL DEFAULT '{}',
    row_count     integer NOT NULL DEFAULT 0,
    repairs       integer NOT NULL DEFAULT 0,
    generator     text NOT NULL,
    cache_hit     boolean NOT NULL DEFAULT false,
    latency_ms    double precision NOT NULL,
    error         text,
    occurred_at   timestamptz NOT NULL,
    recorded_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX query_log_user_time_idx ON query_log (user_id, occurred_at DESC);
CREATE INDEX query_log_time_idx ON query_log (occurred_at DESC);

-- thumbs up or down, with an optional corrected query (from sql.feedback.submitted)
CREATE TABLE feedback (
    event_id       text PRIMARY KEY,
    query_id       text NOT NULL,
    user_id        text NOT NULL,
    rating         text NOT NULL CHECK (rating IN ('up', 'down')),
    question       text NOT NULL,
    sql            text,
    corrected_sql  text,
    comment        text,
    occurred_at    timestamptz NOT NULL,
    recorded_at    timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX feedback_query_idx ON feedback (query_id);

-- question and SQL pairs proposed by feedback; a reviewer approves them into schema_docs
CREATE TABLE example_candidates (
    candidate_id       bigserial PRIMARY KEY,
    feedback_event_id  text NOT NULL UNIQUE REFERENCES feedback (event_id),
    question           text NOT NULL,
    sql                text NOT NULL,
    source             text NOT NULL CHECK (source IN ('thumbs_up', 'correction')),
    status             text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'approved', 'rejected')),
    validation         text NOT NULL DEFAULT '',
    reviewed_by        text,
    reviewed_at        timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX example_candidates_status_idx ON example_candidates (status, created_at);

-- evaluation reports (the API serves the newest one)
CREATE TABLE eval_runs (
    run_id      bigserial PRIMARY KEY,
    generator   text NOT NULL,
    summary     jsonb NOT NULL,
    report      jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
