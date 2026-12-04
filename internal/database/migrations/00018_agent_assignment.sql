-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- The assignment of a run to an agent (design B83): the agent's key, the session of its process
-- that took it and the fence, raised by every assignment, which every frame of the agent about
-- the run must carry. The constraints are added NOT VALID; 00019 validates them.
ALTER TABLE runs ADD COLUMN agent_id uuid;
ALTER TABLE runs ADD COLUMN agent_session uuid;
ALTER TABLE runs ADD COLUMN assignment_fence bigint NOT NULL DEFAULT 0;
ALTER TABLE runs ADD CONSTRAINT runs_agent_id_fkey FOREIGN KEY (agent_id) REFERENCES api_keys (id) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_agent_session CHECK ((agent_id IS NULL) = (agent_session IS NULL)) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_assignment_fence CHECK (assignment_fence >= 0) NOT VALID;
