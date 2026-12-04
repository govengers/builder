-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The stages of an agent's run the server records (design B99): the agent's receipt of its
-- assign and the leader's receipt of its verdict; the assignment's commit is started_at. Nullable
-- columns without a default rewrite nothing, in the facts' partitions neither.
ALTER TABLE runs ADD COLUMN delivered_at timestamptz;
ALTER TABLE runs ADD COLUMN reported_at timestamptz;
ALTER TABLE run_facts ADD COLUMN assign_milliseconds bigint;
ALTER TABLE run_facts ADD COLUMN deliver_milliseconds bigint;
ALTER TABLE run_facts ADD COLUMN report_milliseconds bigint;
