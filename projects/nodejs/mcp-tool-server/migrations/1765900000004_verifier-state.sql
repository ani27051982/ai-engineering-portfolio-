-- Up Migration
-- The audit verifier's state per consumer group: the head of each client's chain as seen on the
-- topic, and call counts per client and outcome. Written in one transaction per event, before the
-- Kafka offset is committed, so a redelivered event is recognised by client_seq and not counted twice.
CREATE TABLE verifier_client_state (
  consumer_group text NOT NULL,
  client_id      text NOT NULL,
  client_seq     integer NOT NULL CHECK (client_seq > 0),
  hash           char(64) NOT NULL CHECK (hash ~ '^[0-9a-f]{64}$'),
  entry_seq      bigint NOT NULL CHECK (entry_seq > 0),
  updated_at     timestamptz NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, client_id)
);

CREATE TABLE verifier_usage (
  consumer_group text NOT NULL,
  client_id      text NOT NULL,
  outcome        text NOT NULL CHECK (outcome IN ('ok', 'denied', 'rate_limited', 'invalid', 'error')),
  calls          bigint NOT NULL CHECK (calls >= 0),
  PRIMARY KEY (consumer_group, client_id, outcome)
);

-- Down Migration
DROP TABLE verifier_usage;
DROP TABLE verifier_client_state;
