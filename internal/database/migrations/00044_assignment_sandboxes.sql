-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The sandbox of an assignment (B90, B99): its kind, `ready` (claimed from the pool) or `cold`, as
-- the agent's `accepted` says, written with the verdict; and its id, as the agent's `released`
-- says, written once at the release (guarded by agent and fence). Nullable, no default: adding them
-- rewrites nothing. 00045 adds the uniqueness of a run's build and of each unit attempt.
ALTER TABLE assignments ADD COLUMN sandbox_kind text;
ALTER TABLE assignments ADD COLUMN sandbox_id text;
ALTER TABLE assignments ADD CONSTRAINT assignments_sandbox_kind CHECK (sandbox_kind IN ('ready', 'cold')) NOT VALID;
ALTER TABLE assignments ADD CONSTRAINT assignments_sandbox_id CHECK (sandbox_id <> '' AND octet_length(sandbox_id) <= 255) NOT VALID;
