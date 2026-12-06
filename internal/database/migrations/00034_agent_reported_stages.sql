-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The stages an agent reports in its `finished` (design B99): the milliseconds of `fetch`,
-- `claim` with its inner stages, `handoff`, `command` and `collect` by name, as the leader
-- recorded them with the run's verdict. A nullable column without a default rewrites nothing.
ALTER TABLE runs ADD COLUMN agent_stages jsonb;
