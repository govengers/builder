-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- The reads that choose a part's shard count (design B135): a project's part runs by recipe and
-- part, the newest first. Concurrently, so the runs table stays writable while it builds; an
-- invalid index left by a failed build is dropped first.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS runs_part_history;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_part_history
    ON runs (project_id, recipe, part, finished_at DESC)
    WHERE parent_run IS NOT NULL;
-- The highest count of a part that did not finish is read from the whole record: the failed part
-- runs alone, the highest first. The summary is model.SummaryKilledForMemory, written out so the
-- planner can prove the query within the index.
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS runs_part_failed;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_part_failed
    ON runs (project_id, recipe, part, shard_total DESC NULLS LAST)
    WHERE parent_run IS NOT NULL AND (timed_out OR summary = 'killed for memory');
RESET lock_timeout;
RESET statement_timeout;
