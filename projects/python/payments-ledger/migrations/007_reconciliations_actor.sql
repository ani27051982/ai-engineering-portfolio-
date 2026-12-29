-- Who uploaded each settlement file. On its own, so that this transaction locks one table
-- only (see 004).
--
-- Author: Animesh Kumar Dubey

ALTER TABLE reconciliations
    ADD COLUMN actor_id   text,
    ADD COLUMN actor_name text;
