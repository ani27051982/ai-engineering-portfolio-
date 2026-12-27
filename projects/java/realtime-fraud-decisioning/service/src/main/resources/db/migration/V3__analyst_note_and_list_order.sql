-- A verdict from Kafka is stored as "[analyst] note": 64 + 3 + 500 characters at most, which the old limit of 500 refused.
ALTER TABLE review_cases DROP CONSTRAINT review_cases_note_check;
ALTER TABLE review_cases ADD CONSTRAINT review_cases_note_check CHECK (length(note) <= 600);

-- The resolved list: last resolved first.
CREATE INDEX review_cases_resolved_idx ON review_cases (resolved_at DESC, transaction_id DESC) WHERE status = 'RESOLVED';
