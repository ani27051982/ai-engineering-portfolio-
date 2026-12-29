-- Index writes whose emb.index.updated event has not been confirmed by Kafka yet.
-- The row is written in the transaction of the index write and removed once the
-- event is on the topic, so a crash (or a broker outage) between the two is
-- noticed when the change event is delivered again, and the event is sent then.
-- A replica of the previous version does not write here; nothing it does breaks.
CREATE TABLE index_announcements (
    tenant_id  text        NOT NULL,
    entity_id  text        NOT NULL,
    version    bigint      NOT NULL,
    event      jsonb       NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, entity_id, version)
);

-- 001 says that the columns copied to entity_chunks make "filters apply during the
-- index scan". They do not: pgvector filters the rows the HNSW scan returns. The
-- query repeats a search that came back short without the vector index (pgstore).
COMMENT ON COLUMN entity_chunks.kind IS 'copied from the entity for entity_chunks_filter_idx and for filtering without a join';
