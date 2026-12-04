-- +goose NO TRANSACTION
-- +goose Up
-- squawk-ignore-file ban-concurrent-index-creation-in-transaction
-- (goose runs this file outside a transaction; squawk assumes one for every file)

-- The running runs of an agent, which its hello and welcome read (B83, B86). Built without
-- blocking the writes of runs (DAT-006).
SET lock_timeout = '5s';
SET statement_timeout = 0;
DROP INDEX CONCURRENTLY IF EXISTS runs_agent_running;
CREATE INDEX CONCURRENTLY IF NOT EXISTS runs_agent_running ON runs (agent_id) WHERE state = 'running' AND agent_id IS NOT NULL;
RESET lock_timeout;
RESET statement_timeout;
