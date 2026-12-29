-- How far the graph is behind the stored chunks. ``index_revision`` is bumped in the same
-- transaction as every change to the chunks; a graph rebuild stores the value it started from,
-- so a rebuild that failed after the chunks were written is repeated by the next run.
-- The embedder names tell a later run which vectors another embedder made (NULL: not known).
-- ``revision_key`` is a new random value at every graph or community write: part of the
-- answer cache key, unique also among several stores behind one Redis.
ALTER TABLE graph_meta
    ADD COLUMN index_revision        bigint NOT NULL DEFAULT 0,
    ADD COLUMN graph_index_revision  bigint NOT NULL DEFAULT 0,
    ADD COLUMN entity_embedder       text,
    ADD COLUMN report_embedder       text,
    ADD COLUMN revision_key          text NOT NULL DEFAULT gen_random_uuid()::text;

-- A store filled by the previous version may hold chunks that never reached the graph:
-- mark it stale once, so the next index run rebuilds the graph (no model call is needed).
UPDATE graph_meta SET index_revision = 1 WHERE revision > 0;
