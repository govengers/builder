-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The parts of a split run, in the order they were queued (their UUIDv7 ids, B136). Built without
-- blocking the writes of runs (DAT-006); a failed build leaves an invalid index, which the drop
-- removes when the migration runs again.
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_parts;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_parts ON runs (parent_run, id) WHERE parent_run IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
