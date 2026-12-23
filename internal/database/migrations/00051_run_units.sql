-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- run_units holds one row per attempt of a unit of a units run: the durable record of its place
-- in the run's queue and of its decision, also of the units that never get an assignment (a
-- compile red, a package the build did not report). A decided or cancelled row is never written
-- again: a retry is a new row with the next attempt.
CREATE TABLE run_units (
    run_id           uuid NOT NULL REFERENCES runs (id) ON DELETE NO ACTION,
    -- the package's import path, as assignments.unit
    unit             text NOT NULL CHECK (unit <> '' AND octet_length(unit) <= 4096),
    attempt          bigint NOT NULL CHECK (attempt > 0),
    -- the package's directory below the workspace
    directory        text NOT NULL CHECK (octet_length(directory) <= 4096),
    -- copied from the run, so the order and estimate reads need no join
    project_id       uuid NOT NULL REFERENCES projects (id) ON DELETE NO ACTION,
    recipe           text NOT NULL,
    binary_index     bigint CHECK (binary_index >= 0),
    binary_sha256    bytea CHECK (octet_length(binary_sha256) = 32),
    rank             bigint NOT NULL CHECK (rank >= 0),
    state            text NOT NULL CHECK (state IN ('queued', 'assigned', 'decided', 'cancelled')),
    -- the agents lost under it (B143)
    requeues         bigint NOT NULL DEFAULT 0 CHECK (requeues BETWEEN 0 AND 2),
    queued_at        timestamptz,
    assignment_id    uuid REFERENCES assignments (id) ON DELETE NO ACTION,
    outcome          text CHECK (outcome IN ('green', 'red', 'errored')),
    source           text CHECK (source IN ('executed', 'build', 'replayed', 'attached')),
    notice           text CHECK (notice IN ('compile-failed', 'no-report', 'not-cached', 'stored-red', 'flaky', 'invalid-name')),
    replayed_run     uuid,
    replayed_unit    text CHECK (octet_length(replayed_unit) <= 4096),
    replayed_attempt bigint CHECK (replayed_attempt > 0),
    full_key         bytea CHECK (octet_length(full_key) = 32),
    duration_ms      bigint CHECK (duration_ms >= 0),
    decided_at       timestamptz,
    -- the attempt's tests; their shape inside is checked where the frame is read
    tests            jsonb CHECK (jsonb_typeof(tests) = 'object'),
    -- a compile red's compiler output, cut by the build
    log              text CHECK (octet_length(log) <= 65536),
    summary          text NOT NULL DEFAULT '' CHECK (octet_length(summary) <= 500),
    PRIMARY KEY (run_id, unit, attempt),
    CHECK ((binary_index IS NULL) = (binary_sha256 IS NULL)),
    CHECK ((state = 'decided') = (outcome IS NOT NULL AND source IS NOT NULL AND decided_at IS NOT NULL)),
    CHECK (state <> 'assigned' OR assignment_id IS NOT NULL),
    CHECK (state NOT IN ('queued', 'assigned') OR queued_at IS NOT NULL),
    CHECK (coalesce(source = 'replayed', false) = (replayed_run IS NOT NULL)),
    CHECK (num_nonnulls(replayed_run, replayed_unit, replayed_attempt) IN (0, 3))
);

-- the queue, read again at a start or resume
CREATE INDEX run_units_queued ON run_units (run_id, rank, unit, attempt) WHERE state = 'queued';
-- a unit's earlier executions, newest first: its estimate and whether it was red last
CREATE INDEX run_units_history ON run_units (project_id, recipe, unit, decided_at DESC)
    WHERE state = 'decided' AND source = 'executed';
-- one unit attempt per assignment; also the foreign key's checks
CREATE UNIQUE INDEX run_units_assignment ON run_units (assignment_id);
