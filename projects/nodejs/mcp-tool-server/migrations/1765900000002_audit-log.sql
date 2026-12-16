-- Up Migration
-- The hash-chained audit log. One row per tool call, written by every server replica into one chain.
--
-- seq is assigned by the writer as head.seq + 1 while it holds the row lock on audit_chain_head, so the
-- chain is gapless and has one order across replicas. A SEQUENCE or identity column is not used
-- because a rolled-back transaction leaves a gap, and a gap would read as a deleted entry.
-- args is json, not jsonb: json keeps the text exactly as written (jsonb rejects \u0000 and
-- normalises), and the hash covers what was written.
CREATE TABLE audit_log (
  seq              bigint PRIMARY KEY CHECK (seq > 0),
  ts               timestamptz NOT NULL,
  client_id        text NOT NULL,
  transport        text NOT NULL CHECK (length(transport) <= 20),
  tool             text NOT NULL CHECK (length(tool) <= 100),
  args             json NOT NULL,
  outcome          text NOT NULL CHECK (outcome IN ('ok', 'denied', 'rate_limited', 'invalid', 'error')),
  reason           text,
  latency_ms       double precision NOT NULL CHECK (latency_ms >= 0),
  prev_hash        char(64) NOT NULL CHECK (prev_hash ~ '^[0-9a-f]{64}$'),
  hash             char(64) NOT NULL UNIQUE CHECK (hash ~ '^[0-9a-f]{64}$'),
  client_seq       integer NOT NULL CHECK (client_seq > 0),
  client_prev_hash char(64) NOT NULL CHECK (client_prev_hash ~ '^[0-9a-f]{64}$'),
  CONSTRAINT audit_log_client_seq_unique UNIQUE (client_id, client_seq)
);
-- Time-range scans over an append-only table: a BRIN index is a few pages and fits insert order.
CREATE INDEX audit_log_ts_brin ON audit_log USING brin (ts);
CREATE INDEX audit_log_outcome_idx ON audit_log (outcome, ts) WHERE outcome <> 'ok';

-- One row: the head of the chain. Writers lock it (SELECT ... FOR UPDATE) to append in one order.
CREATE TABLE audit_chain_head (
  id   boolean PRIMARY KEY DEFAULT true CHECK (id),
  seq  bigint NOT NULL CHECK (seq >= 0),
  hash char(64) NOT NULL
);
INSERT INTO audit_chain_head (id, seq, hash) VALUES (true, 0, repeat('0', 64));

-- The database checks the links itself: a row must follow the row before it, in the global chain and
-- in its client's chain. The entry hash is recomputed by `verify-audit --db`, which needs the
-- canonical JSON of the entry.
CREATE FUNCTION audit_log_check_link() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  previous char(64);
BEGIN
  IF NEW.seq = 1 THEN
    previous := repeat('0', 64);
  ELSE
    EXECUTE format('SELECT hash FROM %I.audit_log WHERE seq = $1', TG_TABLE_SCHEMA) INTO previous USING NEW.seq - 1;
  END IF;
  IF previous IS NULL OR previous <> NEW.prev_hash THEN
    RAISE EXCEPTION 'audit_log: entry % does not link to entry %', NEW.seq, NEW.seq - 1 USING ERRCODE = 'check_violation';
  END IF;

  IF NEW.client_seq = 1 THEN
    previous := repeat('0', 64);
  ELSE
    EXECUTE format('SELECT hash FROM %I.audit_log WHERE client_id = $1 AND client_seq = $2', TG_TABLE_SCHEMA)
      INTO previous USING NEW.client_id, NEW.client_seq - 1;
  END IF;
  IF previous IS NULL OR previous <> NEW.client_prev_hash THEN
    RAISE EXCEPTION 'audit_log: client % entry % does not link to its previous entry', NEW.client_id, NEW.client_seq
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END;
$$;

CREATE TRIGGER audit_log_link BEFORE INSERT ON audit_log FOR EACH ROW EXECUTE FUNCTION audit_log_check_link();

-- Append-only: no UPDATE, DELETE or TRUNCATE, whoever runs them (the application role included).
CREATE FUNCTION audit_log_reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'audit_log is append-only: % is not allowed', TG_OP USING ERRCODE = 'insufficient_privilege';
END;
$$;

CREATE TRIGGER audit_log_no_update_delete BEFORE UPDATE OR DELETE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION audit_log_reject_change();
CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION audit_log_reject_change();

-- Down Migration
DROP TABLE audit_chain_head;
DROP TABLE audit_log;
DROP FUNCTION audit_log_reject_change();
DROP FUNCTION audit_log_check_link();
