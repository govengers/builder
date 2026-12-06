-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- assignments are what the leader hands to an agent (design B83, B123): a run's command (M3; its
-- one assignment's id is the run's own), a units run's build or one attempt of a unit (W11). Each
-- has the agent's key, the session of its process that took it and its fence, which every frame
-- about it carries and which an assignment of the same id raises. The state of an assignment:
-- `assigned` (the agent's slot taken), `finished` (the agent's verdict written) or `given_up` (the
-- leader ended it without one: the agent lost, restarted or revoked, its backstop passed, or the
-- run cancelled). Its outcome, its log's length and the stages the leader saw and the agent
-- reported are its own; the run row of an M3 run is a copy of its one assignment, written in the
-- same transaction. runs.agent_id stays the run's agent: every assignment of a run goes to one
-- agent. 00042 fills the table from the runs agents took before it.
CREATE TABLE assignments (
    id            uuid PRIMARY KEY,
    -- NO ACTION: a run is never deleted while it has assignments
    run_id        uuid NOT NULL REFERENCES runs (id) ON DELETE NO ACTION,
    kind          text NOT NULL CHECK (kind IN ('command', 'build', 'unit')),
    -- a unit's import path and attempt, for a unit only
    unit          text CHECK (unit <> '' AND octet_length(unit) <= 4096),
    attempt       bigint CHECK (attempt > 0),
    agent_id      uuid NOT NULL REFERENCES api_keys (id) ON DELETE NO ACTION,
    agent_session uuid NOT NULL,
    fence         bigint NOT NULL CHECK (fence > 0),
    state         text NOT NULL CHECK (state IN ('assigned', 'finished', 'given_up')),
    assigned_at   timestamptz NOT NULL,
    ended_at      timestamptz,
    verdict       text CHECK (verdict IN ('green', 'red', 'errored')),
    -- an exit status fits 32 bits, as runs.exit_code
    -- squawk-ignore prefer-bigint-over-int
    exit_code     integer,
    summary       text NOT NULL DEFAULT '' CHECK (octet_length(summary) <= 500),
    image_digest  text CHECK (octet_length(image_digest) <= 255),
    log_bytes     bigint CHECK (log_bytes >= 0),
    delivered_at  timestamptz,
    reported_at   timestamptz,
    agent_stages  jsonb,
    CHECK ((kind = 'unit') = (unit IS NOT NULL AND attempt IS NOT NULL)),
    CHECK ((state = 'assigned') = (ended_at IS NULL)),
    CHECK (state <> 'finished' OR verdict IS NOT NULL)
);

-- A run's assignments (B123), and the foreign key's checks.
CREATE INDEX assignments_run ON assignments (run_id);
-- The assignments an agent holds (B83, B86): what its hello and welcome read.
CREATE INDEX assignments_agent_assigned ON assignments (agent_id) WHERE state = 'assigned';

-- runs.agent_session and runs.assignment_fence are no longer written (the assignment holds them),
-- so the pairing of the agent's key with a session on the run goes; both columns go in a later
-- release (TODO.md).
ALTER TABLE runs DROP CONSTRAINT runs_agent_session;
