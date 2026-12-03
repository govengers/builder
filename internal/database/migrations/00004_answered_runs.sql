-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A run answered from the record (design B74): its verdict is the one of an earlier run of the
-- same key, which answered_from names, and saved_seconds is that run's execution time, the time
-- the answer saved. fresh is a run its requester asked to execute whatever the record holds.
-- workspace_commit is the commit a run's workspace was checked out at (P(T) for a pushed
-- snapshot, B67) and execution_policy the fingerprint of the limits and fixed settings it
-- executed under: both are part of the key, and a run without them is no source.
ALTER TABLE runs
    ADD COLUMN fresh boolean NOT NULL DEFAULT false,
    ADD COLUMN answered_from uuid,
    -- seconds of at most a recipe's day
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN saved_seconds integer,
    ADD COLUMN workspace_commit text,
    ADD COLUMN execution_policy text,
    -- the order of the recipe's verdicts of executed runs (judged_order, below)
    ADD COLUMN judged_order bigint;

-- An executed run that the recipe judged green or red takes the next value while it holds its
-- key's lock (design B74): "newest" is this order, never a clock, which can step back. Runs
-- judged before it have none and are no source.
CREATE SEQUENCE runs_judged_order AS bigint;

-- NOT VALID: no scan of runs under this migration's lock; every existing row has none of the new
-- values, and 00006 validates them without blocking writes.
ALTER TABLE runs ADD CONSTRAINT runs_saved_seconds CHECK (saved_seconds BETWEEN 0 AND 86400) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_workspace_commit CHECK (workspace_commit ~ '^[0-9a-f]{40}([0-9a-f]{24})?$') NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_execution_policy CHECK (execution_policy ~ '^sha256:[0-9a-f]{64}$') NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_answered_from_fkey FOREIGN KEY (answered_from) REFERENCES runs (id) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_answered_green CHECK (
    answered_from IS NULL OR (state = 'finished' AND verdict = 'green' AND saved_seconds IS NOT NULL)
) NOT VALID;
