-- Who did each payment step. Empty for the steps from before there was a sign-in.
--
-- Author: Animesh Kumar Dubey

ALTER TABLE payment_events
    ADD COLUMN actor_id   text,
    ADD COLUMN actor_name text;
