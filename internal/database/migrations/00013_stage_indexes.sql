-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The runs the live figures read again at a start (internal/service/figures.go): those that ended
-- today and those that got their slot in the last hour, by those times. Built without blocking
-- the writes of runs (DAT-006); a concurrent build blocks no write, so it has no statement
-- timeout. A failed build leaves an invalid index, which the drop removes when the migration runs
-- again.
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_finished_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_finished_at ON runs (finished_at) WHERE finished_at IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS runs_cancelled_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_cancelled_at ON runs (cancelled_at) WHERE cancelled_at IS NOT NULL;
DROP INDEX CONCURRENTLY IF EXISTS runs_slot_granted_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_slot_granted_at ON runs (slot_granted_at) WHERE slot_granted_at IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
