-- Containment queries on document metadata (metadata @> '{"team": "payments"}') for
-- operators and for the pgvector comparison queries with a filter.
CREATE INDEX documents_metadata_gin ON documents USING gin (metadata jsonb_path_ops);

-- Listing documents of a collection by recency.
CREATE INDEX documents_updated_idx ON documents (collection_id, updated_at DESC);
