-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- A run answered from the record (design B74): its verdict is the one of an earlier run of the
-- same key, which answered_from names, and saved_seconds is that run's execution time, the time
-- the answer saved. fresh is a run its requester asked to execute whatever the record holds.
ALTER TABLE runs
    ADD COLUMN fresh boolean NOT NULL DEFAULT false,
    ADD COLUMN answered_from uuid,
    -- seconds of at most a recipe's day
    -- squawk-ignore prefer-bigint-over-int
    ADD COLUMN saved_seconds integer CHECK (saved_seconds BETWEEN 0 AND 86400);

-- NOT VALID: every existing row has neither, so only the scan is skipped.
ALTER TABLE runs ADD CONSTRAINT runs_answered_from_fkey FOREIGN KEY (answered_from) REFERENCES runs (id) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_answered_green CHECK (
    answered_from IS NULL OR (state = 'finished' AND verdict = 'green' AND saved_seconds IS NOT NULL)
) NOT VALID;
