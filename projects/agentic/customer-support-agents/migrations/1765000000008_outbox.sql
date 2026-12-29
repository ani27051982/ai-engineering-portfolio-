-- Up Migration
-- Events waiting for Kafka. An action's event is written in the same transaction as its result and
-- deleted once the broker has it, so a crash or a broker outage delays it but never loses it.
CREATE TABLE outbox (
  seq        bigserial PRIMARY KEY,
  id         text NOT NULL UNIQUE,
  topic      text NOT NULL,
  key        text NOT NULL,
  payload    jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);

-- Down Migration
DROP TABLE IF EXISTS outbox;
