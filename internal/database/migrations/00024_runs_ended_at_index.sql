-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- When a run ended, finished or cancelled (the runs list's field endedAt): the Live page's
-- "ended today" list filters on it, sorts by it newest first and counts it, and livewire reads it
-- again on every change of runs for every viewer (B43). The order is livewire's: a nullable field
-- descending is NULLS LAST, the id breaks ties ascending. Built without blocking the writes of runs (DAT-006).
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_ended_at;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_ended_at ON runs ((coalesce(finished_at, cancelled_at)) DESC NULLS LAST, id)
    WHERE coalesce(finished_at, cancelled_at) IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
