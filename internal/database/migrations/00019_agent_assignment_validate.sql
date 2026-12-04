-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The constraints of 00018, validated apart so their scan takes no lock that blocks writes.
ALTER TABLE runs VALIDATE CONSTRAINT runs_agent_id_fkey;
ALTER TABLE runs VALIDATE CONSTRAINT runs_agent_session;
ALTER TABLE runs VALIDATE CONSTRAINT runs_assignment_fence;
