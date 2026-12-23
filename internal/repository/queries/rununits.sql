-- name: InsertRunUnit :batchexec
-- A unit attempt as the planner writes it, queued or decided at once; the database's clock says
-- when.
INSERT INTO run_units (
    run_id, unit, attempt, directory, project_id, recipe, binary_index, binary_sha256, rank, state, queued_at,
    outcome, source, notice, replayed_run, replayed_unit, replayed_attempt, full_key, duration_ms, decided_at, tests, log, summary
)
VALUES (
    @run_id, @unit, @attempt, @directory, @project_id, @recipe, sqlc.narg(binary_index), sqlc.narg(binary_sha256), @rank, @state,
    CASE WHEN @state::text = 'queued' THEN clock_timestamp() END,
    sqlc.narg(outcome), sqlc.narg(source), sqlc.narg(notice), sqlc.narg(replayed_run), sqlc.narg(replayed_unit),
    sqlc.narg(replayed_attempt), sqlc.narg(full_key), sqlc.narg(duration_ms),
    CASE WHEN @state::text = 'decided' THEN clock_timestamp() END,
    sqlc.narg(tests), sqlc.narg(log), @summary
);

-- name: MoveRunUnit :execrows
-- A move of a unit attempt, written only while it is as the move saw it: its state, and the
-- requeues that tell one holding of it from the next.
UPDATE run_units SET
    state = @state, requeues = @requeues, assignment_id = sqlc.narg(assignment_id),
    outcome = sqlc.narg(outcome), source = sqlc.narg(source), notice = sqlc.narg(notice),
    replayed_run = sqlc.narg(replayed_run), replayed_unit = sqlc.narg(replayed_unit), replayed_attempt = sqlc.narg(replayed_attempt),
    full_key = sqlc.narg(full_key), duration_ms = sqlc.narg(duration_ms),
    decided_at = CASE WHEN @state::text = 'decided' THEN clock_timestamp() END,
    tests = sqlc.narg(tests), log = sqlc.narg(log), summary = @summary
WHERE run_id = @run_id AND unit = @unit AND attempt = @attempt
    AND state = @expected_state AND requeues = @expected_requeues;

-- name: GetRunUnit :one
SELECT * FROM run_units WHERE run_id = @run_id AND unit = @unit AND attempt = @attempt;

-- name: GetRunUnitByAssignment :one
SELECT * FROM run_units WHERE assignment_id = @assignment_id;

-- name: ListRunUnits :many
-- A page of a run's unit attempts after the one the page before ended with, none for the first
-- page: no unit's name is empty.
SELECT * FROM run_units
WHERE run_id = @run_id AND (unit, attempt) > (@after_unit::text, @after_attempt::bigint)
ORDER BY unit, attempt
LIMIT @maximum;

-- name: ListQueuedRunUnits :many
-- A page of a run's waiting units in the order of their ranks, after the unit the page before
-- ended with; unit and attempt tell units of one rank apart.
SELECT * FROM run_units
WHERE run_id = @run_id AND state = 'queued'
    AND (rank, unit, attempt) > (@after_rank::bigint, @after_unit::text, @after_attempt::bigint)
ORDER BY rank, unit, attempt
LIMIT @maximum;

-- name: ListWaitingUnits :many
-- What each of the projects' running units runs have waiting for a slot, the longest waiting first.
-- Bounded at 1000 projects (fewer than ten exist): one past them is offered only once others drain.
SELECT run.project_id, count(*)::bigint AS units, min(coalesce(run.queued_at, run.created_at))::timestamptz AS since
FROM run_units AS unit
JOIN runs AS run ON run.id = unit.run_id
WHERE unit.state = 'queued' AND run.state = 'running' AND run.project_id = ANY(@projects::uuid[])
GROUP BY run.project_id
ORDER BY since, run.project_id
LIMIT 1000;

-- name: ListRunsWithQueuedUnits :many
-- The running runs of the projects that have units waiting, the oldest first, each with its project.
SELECT run.id, run.project_id FROM runs AS run
WHERE run.state = 'running' AND run.project_id = ANY(@projects::uuid[])
    AND EXISTS (SELECT FROM run_units AS unit WHERE unit.run_id = run.id AND unit.state = 'queued')
ORDER BY run.id;

-- name: HasAssignedRunUnit :one
-- Whether the record holds a unit of the run assigned: its agent's grace and backstops see to the
-- run then (B143).
SELECT EXISTS (SELECT FROM run_units WHERE run_id = @run_id AND state = 'assigned');

-- name: CancelQueuedRunUnits :execrows
UPDATE run_units SET state = 'cancelled' WHERE run_id = @run_id AND state = 'queued';

-- name: TallyRunUnits :one
-- What a run's unit attempts came to, in one row however many there are (B125), and the packages
-- the run has none of.
SELECT (SELECT coalesce(runs.untested_packages, 0) FROM runs WHERE runs.id = @run_id)::bigint AS untested,
       (SELECT coalesce(runs.excluded_packages, 0) FROM runs WHERE runs.id = @run_id)::bigint AS excluded,
       count(*) FILTER (WHERE state IN ('queued', 'assigned')) AS waiting,
       count(*) FILTER (WHERE outcome = 'green') AS green,
       count(*) FILTER (WHERE outcome = 'red') AS red,
       count(*) FILTER (WHERE outcome = 'errored') AS errored,
       count(*) FILTER (WHERE outcome = 'red' AND assignment_id IN
           (SELECT assignments.id FROM assignments WHERE assignments.run_id = @run_id AND assignments.timed_out)) AS timed_out
FROM run_units WHERE run_units.run_id = @run_id;
