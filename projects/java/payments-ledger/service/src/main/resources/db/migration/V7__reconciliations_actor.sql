-- Who uploaded each settlement file. On its own, so that this transaction locks one table only (see V4 and V5).
--
-- Author: Animesh Kumar Dubey

ALTER TABLE reconciliations
    ADD COLUMN actor_id   text,
    ADD COLUMN actor_name text;
