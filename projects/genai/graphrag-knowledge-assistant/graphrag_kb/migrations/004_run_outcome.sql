-- Deleted documents are counted apart from extracted ones, and a run lists the documents
-- that failed ("doc_id: error") and stay pending.
ALTER TABLE extraction_runs
    ADD COLUMN docs_deleted  integer NOT NULL DEFAULT 0,
    ADD COLUMN failures      text[] NOT NULL DEFAULT '{}';
