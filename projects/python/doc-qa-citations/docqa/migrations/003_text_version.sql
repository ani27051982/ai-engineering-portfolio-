-- Which version of the text rules (docqa.text.TEXT_VERSION) a document was read with. Rows
-- that are already there, and rows a process of the previous release still writes, are
-- version 1. A constant default does not rewrite the table, so the lock is short.
ALTER TABLE documents ADD COLUMN text_version integer NOT NULL DEFAULT 1;
