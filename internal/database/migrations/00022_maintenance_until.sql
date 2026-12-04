-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The end of the object collection's window that refused a push of a waiting run (design B66,
-- B117): the run's waiting deadline moved to it plus the drain's bound, so a restart keeps it.
-- NULL for every run no window refused. A nullable column without a default rewrites nothing.
ALTER TABLE runs ADD COLUMN maintenance_until timestamptz;

-- A run whose deadline a window moved and that got no push by it ends errored without a commit
-- (B66): the check that every run past waiting has a commit allows exactly that case, its state
-- spelled out, since a NULL verdict would make a looser condition NULL, which a check passes.
-- Dropping the old check and adding the new one NOT VALID scans no row under this file's ACCESS
-- EXCLUSIVE lock (DAT-006); every row holds the old check, which implies the new one, and the
-- next migration validates them under a lock that blocks no write.
ALTER TABLE runs DROP CONSTRAINT runs_check4;
ALTER TABLE runs ADD CONSTRAINT runs_commit CHECK (
    state IN ('waiting', 'cancelled') OR commit_hash IS NOT NULL
    OR (state = 'finished' AND verdict = 'errored' AND maintenance_until IS NOT NULL)
) NOT VALID;
