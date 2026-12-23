-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The builds' and units' assignments by when they ended, what every start and resume of a server
-- asks for (B89): without it that read takes the whole table. Built without blocking the writes of
-- assignments (DAT-006); a failed build leaves an invalid index, which the drop removes when the
-- migration runs again.
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS assignments_ended;
CREATE INDEX CONCURRENTLY IF NOT EXISTS assignments_ended ON assignments (ended_at, id) WHERE state <> 'assigned' AND kind <> 'command';
RESET lock_timeout;
RESET statement_timeout;
