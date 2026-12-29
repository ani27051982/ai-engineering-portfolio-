-- Who decided a held payment. Empty for the cases from before there was a sign-in.
--
-- Author: Animesh Kumar Dubey

ALTER TABLE review_cases
    ADD COLUMN reviewer_id   text,
    ADD COLUMN reviewer_name text;
