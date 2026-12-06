-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The request id a client sends with a request of a run (design B131): a request repeated with the
-- same key, project and request id answers the run the first one created, so a client that never
-- learned the answer of a commit whose outcome was unknown retries without a second run. Nullable,
-- no default: adding it rewrites nothing; a request without one creates a run as before.
ALTER TABLE runs ADD COLUMN request_id uuid;
