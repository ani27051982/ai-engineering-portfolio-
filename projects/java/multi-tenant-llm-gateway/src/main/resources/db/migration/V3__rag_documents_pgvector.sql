-- RAG document store with pgvector. The extension is created in public so that dropping an
-- application schema never drops it; the type and operator class are schema-qualified.
CREATE EXTENSION IF NOT EXISTS vector WITH SCHEMA public;

CREATE TABLE documents (
    tenant_id   text        NOT NULL REFERENCES tenants (tenant_id) ON DELETE CASCADE,
    document_id text        NOT NULL CHECK (length(document_id) BETWEEN 1 AND 200),
    chunk_count integer     NOT NULL CHECK (chunk_count >= 0),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, document_id)
);

CREATE TABLE document_chunks (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id   text    NOT NULL,
    document_id text    NOT NULL,
    chunk_index integer NOT NULL CHECK (chunk_index >= 0),
    content     text    NOT NULL,
    embedding   public.vector(${embedding_dimensions}) NOT NULL,
    FOREIGN KEY (tenant_id, document_id) REFERENCES documents (tenant_id, document_id) ON DELETE CASCADE,
    UNIQUE (tenant_id, document_id, chunk_index)
);

-- Cosine distance, matching the L2-normalised embeddings. Queries also filter on tenant_id.
CREATE INDEX document_chunks_embedding_hnsw
    ON document_chunks USING hnsw (embedding public.vector_cosine_ops) WITH (m = 16, ef_construction = 64);
CREATE INDEX document_chunks_tenant_idx ON document_chunks (tenant_id);

-- Defence in depth for tenant isolation. Every query the gateway runs already filters on
-- tenant_id; these policies also hide other tenants' rows from a query that forgets the filter,
-- provided the gateway connects as a role that is neither superuser nor BYPASSRLS. The gateway
-- sets app.tenant_id per transaction with set_config(..., true). Unset means no rows.
ALTER TABLE documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE documents FORCE ROW LEVEL SECURITY;
CREATE POLICY documents_tenant_isolation ON documents
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));

ALTER TABLE document_chunks ENABLE ROW LEVEL SECURITY;
ALTER TABLE document_chunks FORCE ROW LEVEL SECURITY;
CREATE POLICY document_chunks_tenant_isolation ON document_chunks
    USING (tenant_id = current_setting('app.tenant_id', true))
    WITH CHECK (tenant_id = current_setting('app.tenant_id', true));
