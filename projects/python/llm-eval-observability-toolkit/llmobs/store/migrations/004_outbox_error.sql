-- An event Kafka refuses for good (too large) must not stop the outbox: the relay takes it out of the
-- queue by setting published_at and keeps the reason here. NULL for every event that was published.
-- Adding a nullable column takes one short lock and does not disturb the previous version.
--
-- Author: Animesh Kumar Dubey
ALTER TABLE outbox ADD COLUMN IF NOT EXISTS error TEXT;
