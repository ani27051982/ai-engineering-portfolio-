-- Prediction log: one row per version that scored a request, from every replica.
-- The comparison report is computed from it in SQL.

CREATE TABLE prediction_log (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    model_name   text NOT NULL,
    -- A comparison window starts when the candidate changes, on reset, promote or rollback.
    window_id    text NOT NULL CHECK (length(window_id) BETWEEN 1 AND 64),
    request_id   text NOT NULL CHECK (length(request_id) BETWEEN 1 AND 200),
    version      text NOT NULL,
    role         text NOT NULL CHECK (role IN ('served', 'mirror')),
    route        text NOT NULL CHECK (route IN ('production', 'shadow', 'canary')),
    prediction   integer,
    probability  double precision CHECK (probability >= 0 AND probability <= 1),
    latency_ms   double precision NOT NULL CHECK (latency_ms >= 0),
    error        text,
    event_id     uuid,
    replica      text,
    occurred_at  timestamptz NOT NULL,
    logged_at    timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT scored_or_failed CHECK (
        (error IS NULL AND prediction IS NOT NULL AND probability IS NOT NULL)
        OR (error IS NOT NULL AND prediction IS NULL AND probability IS NULL)
    ),
    -- Idempotency: a redelivered prediction.logged event (same request, same version,
    -- same window) is ignored by ON CONFLICT DO NOTHING. The leading columns also serve
    -- the report's WHERE model_name = ? AND window_id = ? filter.
    CONSTRAINT prediction_log_once UNIQUE (model_name, window_id, request_id, version)
);

-- Cheap index for time based retention (DELETE ... WHERE logged_at < now() - interval).
CREATE INDEX prediction_log_logged_at_brin ON prediction_log USING brin (logged_at);
