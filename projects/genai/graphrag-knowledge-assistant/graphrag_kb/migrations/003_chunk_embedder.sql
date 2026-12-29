-- The embedder that made a chunk's vector (NULL: written by a version that did not record it).
ALTER TABLE chunks ADD COLUMN embedder text;
