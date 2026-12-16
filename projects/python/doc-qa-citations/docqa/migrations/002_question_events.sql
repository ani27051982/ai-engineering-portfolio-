-- question.answered events as the analytics consumer reads them from Kafka. The
-- event_id primary key makes the sink idempotent: a redelivered event is ignored.
CREATE TABLE question_events (
    event_id         text        PRIMARY KEY CHECK (event_id ~ '^[0-9a-f]{32}$'),
    occurred_at      timestamptz NOT NULL,
    question_sha256  text        NOT NULL,
    refused          boolean     NOT NULL,
    reason           text,
    support          real        NOT NULL CHECK (support BETWEEN 0 AND 1),
    citation_count   integer     NOT NULL CHECK (citation_count >= 0),
    latency_ms       real        NOT NULL CHECK (latency_ms >= 0),
    generator        text        NOT NULL,
    retrieval_mode   text,
    cache_hit        boolean     NOT NULL DEFAULT false,
    top_doc_id       text,
    top_page         integer
);
CREATE INDEX question_events_occurred_at_idx ON question_events (occurred_at);

-- Daily aggregates, computed when read.
CREATE VIEW question_daily AS
SELECT date_trunc('day', occurred_at)::date              AS day,
       count(*)                                         AS questions,
       count(*) FILTER (WHERE refused)                  AS refused,
       round(avg(refused::int)::numeric, 4)             AS refusal_rate,
       round(avg(support)::numeric, 4)                  AS mean_support,
       round(avg(latency_ms)::numeric, 2)               AS mean_latency_ms,
       count(*) FILTER (WHERE cache_hit)                AS cache_hits,
       count(DISTINCT question_sha256)                  AS distinct_questions
FROM question_events
GROUP BY 1;
