-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- The runs whose files housekeeping still keeps, by the end of the run, oldest first (design
-- B75): a pass reads the oldest of them and the age of the oldest. Concurrently, so the runs
-- table stays writable while it builds.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_retained
    ON runs ((coalesce(finished_at, cancelled_at)), id)
    WHERE files_pruned_at IS NULL AND state IN ('finished', 'cancelled');
RESET lock_timeout;
RESET statement_timeout;
