-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- files_pruned_at is when housekeeping took a run's files (its directory runs/<run id>/ with the log)
-- and its accepted ref (design B75). It is set before anything is removed, so a run that has it
-- never serves its log again, and a pass that stopped in the middle is completed by the next one.
-- The row itself stays. A nullable column without a default rewrites nothing.
ALTER TABLE runs ADD COLUMN files_pruned_at timestamptz;

-- NOT VALID: no existing row has the column set, so only the scan is skipped.
ALTER TABLE runs ADD CONSTRAINT runs_files_pruned_ended CHECK (
    files_pruned_at IS NULL OR state IN ('finished', 'cancelled')
) NOT VALID;
