-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The agents' runs that ended, by their end and id, which a start reads page after page for the
-- copies of the runs that ended within the log's completion bound (B89), without scanning the
-- runs' history. Built without blocking the writes of runs (DAT-006).
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_agent_ended;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_agent_ended ON runs ((coalesce(finished_at, cancelled_at)), id)
    WHERE agent_id IS NOT NULL AND state IN ('finished', 'cancelled');
RESET lock_timeout;
RESET statement_timeout;
