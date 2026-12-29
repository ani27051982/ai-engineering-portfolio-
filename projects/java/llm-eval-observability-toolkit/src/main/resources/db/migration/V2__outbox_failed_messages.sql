-- A message the broker can never accept (too large) is marked as failed instead of stopping the relay for good.
-- Two nullable columns, so the change is instant and the previous version keeps working beside it.
-- Author: Animesh Kumar Dubey

ALTER TABLE outbox
    ADD COLUMN failed_at timestamptz,
    ADD COLUMN error     text;
