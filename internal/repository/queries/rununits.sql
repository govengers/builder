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
-- A page of every run's waiting units in the order of their runs and ranks, after the unit the
-- page before ended with; unit and attempt tell units of one rank apart.
SELECT * FROM run_units
WHERE state = 'queued'
    AND (run_id, rank, unit, attempt) > (@after_run::uuid, @after_rank::bigint, @after_unit::text, @after_attempt::bigint)
ORDER BY run_id, rank, unit, attempt
LIMIT @maximum;

-- name: CancelQueuedRunUnits :execrows
UPDATE run_units SET state = 'cancelled' WHERE run_id = @run_id AND state = 'queued';
