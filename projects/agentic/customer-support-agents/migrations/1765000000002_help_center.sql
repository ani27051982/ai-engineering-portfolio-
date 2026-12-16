-- Up Migration
-- Help-centre chunks for hybrid retrieval: a tsvector for keyword ranking (GIN) and a 384-dimension
-- embedding for vector ranking (HNSW, cosine). The two rankings are fused with RRF in the application.
CREATE TABLE help_chunks (
  id          text PRIMARY KEY,
  article_id  text NOT NULL,
  title       text NOT NULL,
  kind        text NOT NULL,
  sku         text,
  text        text NOT NULL,
  embedder    text NOT NULL,
  embedding   vector(384) NOT NULL,
  tsv         tsvector GENERATED ALWAYS AS (to_tsvector('english', title || ' ' || text)) STORED
);
CREATE INDEX help_chunks_tsv ON help_chunks USING gin (tsv);
CREATE INDEX help_chunks_embedding ON help_chunks USING hnsw (embedding vector_cosine_ops);

-- Down Migration
DROP TABLE IF EXISTS help_chunks;
