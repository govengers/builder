-- name: PageRunUnits :many
-- A page of a run's unit attempts as a person reads them: what failed first, then what still
-- runs or waits, then the rest; by unit and attempt within that. The run's part of the primary
-- key is read and sorted: a run has some thousand rows at the most. Of an attempt's tests only
-- what is shown leaves the database: their counts, how many the results kept and the names of
-- at most ten failed ones.
SELECT run_units.unit, run_units.attempt, run_units.directory, run_units.state, run_units.assignment_id, run_units.outcome,
    run_units.source, run_units.notice, run_units.duration_ms, run_units.decided_at, run_units.log, run_units.summary,
    assignments.agent_id, api_keys.name AS agent_name, assignments.assigned_at,
    (run_units.tests IS NOT NULL)::boolean AS has_tests,
    coalesce((run_units.tests ->> 'passed')::bigint, 0)::bigint AS passed,
    coalesce((run_units.tests ->> 'failed')::bigint, 0)::bigint AS failed,
    coalesce((run_units.tests ->> 'skipped')::bigint, 0)::bigint AS skipped,
    coalesce(jsonb_array_length(nullif(run_units.tests -> 'tests', 'null'::jsonb)), 0)::bigint AS kept,
    ARRAY(
        SELECT test ->> 'name' FROM jsonb_array_elements(nullif(run_units.tests -> 'tests', 'null'::jsonb)) WITH ORDINALITY AS listed (test, place)
        WHERE test ->> 'result' = 'FAIL' ORDER BY place LIMIT 10
    )::text[] AS failed_tests
FROM run_units
LEFT JOIN assignments ON assignments.id = run_units.assignment_id
LEFT JOIN api_keys ON api_keys.id = assignments.agent_id
WHERE run_units.run_id = @run_id
ORDER BY CASE
    WHEN run_units.outcome = 'red' THEN 0
    WHEN run_units.outcome = 'errored' THEN 1
    WHEN run_units.state = 'assigned' THEN 2
    WHEN run_units.state = 'queued' THEN 3
    WHEN run_units.outcome = 'green' THEN 4
    ELSE 5
END, run_units.unit, run_units.attempt
LIMIT @maximum OFFSET @skipped;

-- name: CountRunUnitsByState :many
-- A run's unit attempts counted by what a count is made of; their sum is the run's rows.
SELECT state, outcome, notice, count(*) AS units FROM run_units
WHERE run_id = @run_id
GROUP BY state, outcome, notice
-- far above the states, outcomes and notices there are together
LIMIT 200;

-- name: FindRunUnit :one
-- The attempt of a unit named by its import path or else its directory: the attempt asked for,
-- the newest one without. With it, read at once, its run's state and its assignment's fence.
SELECT sqlc.embed(run_units), runs.state AS run_state, assignments.fence
FROM run_units
JOIN runs ON runs.id = run_units.run_id
LEFT JOIN assignments ON assignments.id = run_units.assignment_id
WHERE run_units.run_id = @run_id AND (run_units.unit = @name OR run_units.directory = @name)
    AND (sqlc.narg(attempt)::bigint IS NULL OR run_units.attempt = sqlc.narg(attempt))
ORDER BY run_units.unit = @name DESC, run_units.attempt DESC
LIMIT 1;

-- name: ListUnloggedRunUnits :many
-- The run's decided attempts whose line its log lacks, in the order they ended (B128), with what
-- the line says and what their assignment says of its log, for the whole page at once.
SELECT run_units.unit, run_units.attempt, run_units.assignment_id, run_units.outcome, run_units.source, run_units.notice,
    run_units.duration_ms, run_units.log, api_keys.name AS agent_name, assignments.log_bytes, assignments.fence,
    assignments.agent_id, assignments.state AS assignment_state, assignments.ended_at, assignments.summary
FROM run_units
LEFT JOIN assignments ON assignments.id = run_units.assignment_id
LEFT JOIN api_keys ON api_keys.id = assignments.agent_id
WHERE run_units.run_id = @run_id AND run_units.state = 'decided' AND NOT EXISTS (
    SELECT 1 FROM run_unit_lines
    WHERE run_unit_lines.run_id = run_units.run_id AND run_unit_lines.unit = run_units.unit AND run_unit_lines.attempt = run_units.attempt
)
ORDER BY run_units.decided_at, run_units.unit, run_units.attempt
LIMIT @maximum;

-- name: ListLoggedRunUnits :many
-- The run's attempts whose line its log holds, in the order they ended: what a log whose file was
-- lost is written anew from.
SELECT run_units.unit, run_units.attempt, run_units.assignment_id, run_units.outcome, run_units.source, run_units.notice,
    run_units.duration_ms, run_units.log, api_keys.name AS agent_name, assignments.log_bytes, assignments.fence,
    assignments.agent_id, assignments.state AS assignment_state, assignments.ended_at, assignments.summary
FROM run_units
JOIN run_unit_lines ON run_unit_lines.run_id = run_units.run_id AND run_unit_lines.unit = run_units.unit AND run_unit_lines.attempt = run_units.attempt
LEFT JOIN assignments ON assignments.id = run_units.assignment_id
LEFT JOIN api_keys ON api_keys.id = assignments.agent_id
WHERE run_units.run_id = @run_id
ORDER BY run_units.decided_at, run_units.unit, run_units.attempt
LIMIT @maximum OFFSET @skip::bigint;

-- name: MarkRunUnitLogged :exec
INSERT INTO run_unit_lines (run_id, unit, attempt) VALUES (@run_id, @unit, @attempt) ON CONFLICT DO NOTHING;

-- name: OweRunUnitLog :exec
INSERT INTO run_unit_logs (run_id) VALUES (@run_id) ON CONFLICT DO NOTHING;

-- name: ListRunUnitLogsOwed :many
SELECT run_id FROM run_unit_logs WHERE NOT settled AND run_id > @after ORDER BY run_id LIMIT @maximum;

-- name: CommitRunUnitLog :execrows
-- Counts what was appended to the run's log, only while it counts what the writer read.
UPDATE run_unit_logs SET length = @length, build_done = @build_done
WHERE run_id = @run_id AND length = @counted AND NOT settled;

-- name: LockRunUnitLog :one
-- How many bytes of the run's log count once no write of its row is under way.
SELECT length FROM run_unit_logs WHERE run_id = @run_id FOR UPDATE;

-- name: SettleRunUnitLog :execrows
-- Nothing more comes into the log: its files are gone, or the run ended, the build's share is in and
-- every decided attempt has its line.
UPDATE run_unit_logs SET settled = true
WHERE run_unit_logs.run_id = @run_id AND NOT settled AND (
    EXISTS (SELECT 1 FROM run_files WHERE run_files.run_id = @run_id AND run_files.pruned_at IS NOT NULL)
    OR build_done
        AND EXISTS (SELECT 1 FROM runs WHERE runs.id = @run_id AND runs.state IN ('finished', 'cancelled'))
        AND NOT EXISTS (
            SELECT 1 FROM run_units
            WHERE run_units.run_id = @run_id AND run_units.state = 'decided' AND NOT EXISTS (
                SELECT 1 FROM run_unit_lines
                WHERE run_unit_lines.run_id = run_units.run_id AND run_unit_lines.unit = run_units.unit AND run_unit_lines.attempt = run_units.attempt
            )
        )
);

-- name: GetRunUnitJournal :one
-- What the writer and a reader of a units run's own log go by, read in one statement: the run, its
-- log's row, and its build, the latest if it was given out again.
SELECT runs.state AS run_state, run_files.pruned_at AS files_pruned_at, run_unit_logs.length, run_unit_logs.build_done,
    run_unit_logs.settled, build.id AS build_id, build.fence AS build_fence, build.state AS build_state,
    build.agent_stages AS build_stages, build.log_bytes AS build_log_bytes
FROM runs
LEFT JOIN run_files ON run_files.run_id = runs.id
LEFT JOIN run_unit_logs ON run_unit_logs.run_id = runs.id
LEFT JOIN assignments AS build ON build.run_id = runs.id AND build.kind = 'build'
WHERE runs.id = @run_id
ORDER BY build.assigned_at DESC, build.id DESC
LIMIT 1;

-- name: GetAttemptStanding :one
-- What says whether more may come into the log of a build's or unit's assignment, and how its
-- stream ends, read in one statement.
SELECT runs.state AS run_state, runs.verdict AS run_verdict, run_files.pruned_at AS files_pruned_at,
    assignments.fence, assignments.state AS assignment_state, assignments.verdict, assignments.exit_code, assignments.timed_out,
    run_units.state AS unit_state, run_units.source AS unit_source, run_units.outcome AS unit_outcome
FROM runs
JOIN assignments ON assignments.run_id = runs.id AND assignments.id = @assignment_id
LEFT JOIN run_units ON run_units.run_id = runs.id AND run_units.unit = assignments.unit AND run_units.attempt = assignments.attempt
LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.id = @run_id;
