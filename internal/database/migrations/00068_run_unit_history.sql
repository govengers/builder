-- +goose NO TRANSACTION
-- +goose Up
-- Session settings: there is no transaction for SET LOCAL.
SET lock_timeout = '5s';
SET statement_timeout = '600s';
-- What the order of a run's units reads (design B124): a unit's last executed durations, the newest
-- run of a project's recipe that executed a unit, and the earlier runs of a line. Concurrently, so
-- both tables stay writable while it builds; an invalid index left by a failed build is dropped
-- first.
-- goose runs this file outside a transaction (NO TRANSACTION above)
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS run_units_history;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS run_units_history
    ON run_units (project_id, recipe, unit, decided_at DESC)
    WHERE state = 'decided' AND source = 'executed';
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS run_units_executed_runs;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS run_units_executed_runs
    ON run_units (project_id, recipe, run_id DESC)
    WHERE state = 'decided' AND source = 'executed';
-- squawk-ignore ban-concurrent-index-creation-in-transaction
DROP INDEX CONCURRENTLY IF EXISTS runs_line_history;
-- squawk-ignore ban-concurrent-index-creation-in-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_line_history
    ON runs (project_id, line, recipe, id DESC)
    WHERE line IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
