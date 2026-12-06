-- +goose Up
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '60s';

-- unit_input_sets are the input sets of executed units (design B121, B122): the paths outside its
-- closure a unit's test binary was seen to read and the environment variables it read, kept per
-- project and static key, one set per execution that stored a result, never one of a partial
-- execution. The newest set of a project's static key gives its next full key; a result row names
-- the set its own key was computed from, which an attached unit recomputes its key from (B126).
-- A set never crosses a project. Both tables only grow until their pruning (W17's row, a follow-up).
CREATE TABLE unit_input_sets (
    id          uuid PRIMARY KEY DEFAULT uuidv7(),
    project_id  uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    static_key  bytea NOT NULL CHECK (octet_length(static_key) = 32),
    -- relative paths of the tree and variable names from an input log of at most 1 MiB (B123):
    -- each takes at least one byte of it, so no log within the bound passes these counts
    paths       text[] NOT NULL CHECK (cardinality(paths) <= 1048576),
    environment text[] NOT NULL CHECK (cardinality(environment) <= 1048576),
    -- the execution that read them: its run, unit (the import path) and attempt; no foreign key,
    -- a set outlives its run's record under B75's retention
    run_id      uuid NOT NULL,
    unit        text NOT NULL CHECK (unit <> '' AND octet_length(unit) <= 4096),
    attempt     bigint NOT NULL CHECK (attempt > 0),
    stored_at   timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (project_id, run_id, unit, attempt)
);

-- The newest set of a project's static key (UnitResultRepository.NewestInputSet).
CREATE INDEX unit_input_sets_newest ON unit_input_sets (project_id, static_key, stored_at DESC, id DESC);

-- unit_results are the stored results of units (design B122): one row per project, full key and
-- trust, the newest write of each standing. A clean run replays only the clean row, a snapshot run
-- the newer of the two, so a snapshot run's write never takes a clean run's replay (B115). Only
-- green and red are stored: errored says nothing about the inputs.
CREATE TABLE unit_results (
    project_id    uuid NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    full_key      bytea NOT NULL CHECK (octet_length(full_key) = 32),
    trust         text NOT NULL CHECK (trust IN ('clean', 'snapshot')),
    outcome       text NOT NULL CHECK (outcome IN ('green', 'red')),
    -- the execution that judged it, and its log's location: the unit's assignment (B123)
    run_id        uuid NOT NULL,
    unit          text NOT NULL CHECK (unit <> '' AND octet_length(unit) <= 4096),
    attempt       bigint NOT NULL CHECK (attempt > 0),
    assignment_id uuid NOT NULL,
    duration_milliseconds bigint NOT NULL CHECK (duration_milliseconds >= 0),
    -- its tests' outcomes and durations (test2json): optional detail the repository summarises to
    -- 1 MiB of its own encoding (B123), tests_omitted the ones it left out; the CHECK is a backstop
    -- with headroom for jsonb's longer text form
    tests         jsonb NOT NULL CHECK (jsonb_typeof(tests) = 'array' AND octet_length(tests::text) <= 2097152),
    tests_omitted bigint NOT NULL CHECK (tests_omitted >= 0),
    -- the set of the row's own execution, of the same project (UnitResultRepository.Store checks
    -- it). NO ACTION: a set a row names is never removed, and a project's delete still removes
    -- both tables' rows in one statement, which RESTRICT would refuse.
    input_set_id  uuid NOT NULL REFERENCES unit_input_sets (id) ON DELETE NO ACTION,
    judged_at     timestamptz NOT NULL,
    PRIMARY KEY (project_id, full_key, trust)
);

-- A set's results, for the foreign key's checks when W17 removes sets.
CREATE INDEX unit_results_input_set ON unit_results (input_set_id);
