-- The hash-chained audit log of every tool call, policy decision and action (the same design as
-- the mcp-tool-server project). seq is assigned as head.seq + 1 under the row lock of audit_head,
-- so the chain is gapless and has one order across workers. args is json, not jsonb, so the
-- stored text is what was hashed.
CREATE TABLE audit_log (
  seq          bigint PRIMARY KEY CHECK (seq > 0),
  ts           timestamptz NOT NULL,
  incident_id  text,
  run_id       text,
  actor        text NOT NULL,
  kind         text NOT NULL CHECK (kind IN ('tool_call', 'policy', 'action', 'approval')),
  name         text NOT NULL,
  args         json NOT NULL,
  outcome      text NOT NULL,
  reason       text,
  prev_hash    char(64) NOT NULL CHECK (prev_hash ~ '^[0-9a-f]{64}$'),
  hash         char(64) NOT NULL UNIQUE CHECK (hash ~ '^[0-9a-f]{64}$')
);
CREATE INDEX audit_log_incident_idx ON audit_log (incident_id, seq);

CREATE TABLE audit_head (
  id    boolean PRIMARY KEY DEFAULT true CHECK (id),
  seq   bigint NOT NULL CHECK (seq >= 0),
  hash  char(64) NOT NULL
);
INSERT INTO audit_head (id, seq, hash) VALUES (true, 0, repeat('0', 64));

-- The database checks each link itself; the entry hash is recomputed by verify-audit.
CREATE FUNCTION audit_log_check_link() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
  previous char(64);
BEGIN
  IF NEW.seq = 1 THEN
    previous := repeat('0', 64);
  ELSE
    EXECUTE format('SELECT hash FROM %I.audit_log WHERE seq = $1', TG_TABLE_SCHEMA)
      INTO previous USING NEW.seq - 1;
  END IF;
  IF previous IS NULL OR previous <> NEW.prev_hash THEN
    RAISE EXCEPTION 'audit_log: entry % does not link to entry %', NEW.seq, NEW.seq - 1
      USING ERRCODE = 'check_violation';
  END IF;
  RETURN NEW;
END;
$$;
CREATE TRIGGER audit_log_link BEFORE INSERT ON audit_log
  FOR EACH ROW EXECUTE FUNCTION audit_log_check_link();

-- Append-only, whoever runs the statement.
CREATE FUNCTION audit_log_reject_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
  RAISE EXCEPTION 'audit_log is append-only: % is not allowed', TG_OP
    USING ERRCODE = 'insufficient_privilege';
END;
$$;
CREATE TRIGGER audit_log_no_update_delete BEFORE UPDATE OR DELETE ON audit_log
  FOR EACH ROW EXECUTE FUNCTION audit_log_reject_change();
CREATE TRIGGER audit_log_no_truncate BEFORE TRUNCATE ON audit_log
  FOR EACH STATEMENT EXECUTE FUNCTION audit_log_reject_change();
