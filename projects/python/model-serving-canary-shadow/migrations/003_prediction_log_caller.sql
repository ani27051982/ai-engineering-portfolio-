-- request_id is now one id per POST /predict call, made by the gateway, so every call of a
-- caller is counted. This column keeps the id that the caller sent (X-Request-ID or
-- request_id in the body), which only decides the canary bucket. It is empty in rows written
-- by gateways of the previous version: there request_id is the caller's id.
ALTER TABLE prediction_log ADD COLUMN caller_id text;
