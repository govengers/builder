-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- The answers of a run (design B74, B75): housekeeping keeps a source's files while a run it
-- answered is within the retention, and reads the answers of each run it may mark through this
-- index. Concurrently, so the runs table stays writable while it builds. A build that failed
-- leaves an invalid index behind: it is dropped first, so the next attempt builds it anew.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS runs_answered_from;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_answered_from ON runs (answered_from, finished_at) WHERE answered_from IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
