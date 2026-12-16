-- Up Migration
-- Incident tickets (the synthetic tracker) and the outcome of each ticket request.
-- request_id is unique on both tables: a redelivered or duplicated incident.requested command can
-- never open a second ticket, even when two workers handle it at the same time.
CREATE SEQUENCE incident_ticket_number_seq START 3001;

CREATE TABLE incident_tickets (
  id          text PRIMARY KEY CHECK (id ~ '^INC-[0-9]{4,}$'),
  request_id  text NOT NULL CHECK (request_id ~ '^req-'),
  service     text NOT NULL,
  severity    text NOT NULL CHECK (severity IN ('sev1', 'sev2', 'sev3', 'sev4')),
  title       text NOT NULL CHECK (length(title) BETWEEN 5 AND 120),
  description text NOT NULL DEFAULT '' CHECK (length(description) <= 2000),
  created_by  text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT incident_tickets_request_id_unique UNIQUE (request_id)
);
CREATE INDEX incident_tickets_service_idx ON incident_tickets (service, created_at DESC);

CREATE TABLE ticket_requests (
  request_id   text PRIMARY KEY CHECK (request_id ~ '^req-'),
  status       text NOT NULL CHECK (status IN ('created', 'failed')),
  service      text NOT NULL,
  severity     text NOT NULL,
  title        text NOT NULL,
  requested_by text NOT NULL,
  requested_at timestamptz NOT NULL,
  ticket_id    text REFERENCES incident_tickets (id),
  attempts     integer NOT NULL CHECK (attempts >= 0),
  error        text CHECK (length(error) <= 500),
  updated_at   timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT ticket_requests_created_has_ticket CHECK ((status = 'created') = (ticket_id IS NOT NULL))
);
CREATE INDEX ticket_requests_requester_idx ON ticket_requests (requested_by, requested_at DESC);

-- Down Migration
DROP TABLE ticket_requests;
DROP TABLE incident_tickets;
DROP SEQUENCE incident_ticket_number_seq;
