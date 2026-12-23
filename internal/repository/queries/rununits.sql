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

-- name: SetRunUnitContradiction :exec
-- The run whose stored green a red attempt contradicts (B160).
UPDATE run_units SET contradicted_run = @contradicted_run WHERE run_id = @run_id AND unit = @unit AND attempt = @attempt;

-- name: HasFullUnitRun :one
-- Whether a finished run of the project's recipe, requested within the last within_seconds,
-- executed every unit it could (B160): a unit that is no package name never executes, every other
-- attempt is an execution that ended green or red.
SELECT EXISTS (
    SELECT FROM runs AS earlier
    WHERE earlier.project_id = @project_id AND earlier.recipe = @recipe AND earlier.state = 'finished'
        AND earlier.created_at >= clock_timestamp() - make_interval(secs => @within_seconds::double precision)
        AND EXISTS (SELECT FROM run_units AS done WHERE done.run_id = earlier.id AND done.source = 'executed')
        AND NOT EXISTS (
            SELECT FROM run_units AS other
            WHERE other.run_id = earlier.id AND other.notice IS DISTINCT FROM 'invalid-name'
                AND (other.state <> 'decided' OR other.source <> 'executed' OR other.outcome = 'errored')
        )
);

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
-- What the named units runs have waiting for a slot, by project, the longest waiting first (B139).
-- The runs are those the dispatch knows the agent may take: read by primary key.
SELECT run.project_id, count(*)::bigint AS units, min(coalesce(run.queued_at, run.created_at))::timestamptz AS since
FROM run_units AS unit
JOIN runs AS run ON run.id = unit.run_id
WHERE unit.state = 'queued' AND run.state = 'running' AND run.id = ANY(@runs::uuid[])
GROUP BY run.project_id
ORDER BY since, run.project_id;

-- name: ListRunsToHandOut :many
-- Of the named runs those a hand-out takes units of, at most free of each project of the quota:
-- each has a unit waiting, so these fill it. In the order their units go out (B124), by the time
-- they were queued, a run with a red unit as if queued red_penalty later.
WITH open AS (
    SELECT run.id, run.project_id, coalesce(run.queued_at, run.created_at)
        + CASE WHEN EXISTS (SELECT FROM run_units AS red WHERE red.run_id = run.id AND red.outcome = 'red')
            THEN make_interval(secs => @red_penalty_seconds::double precision) ELSE interval '0' END AS since
    FROM runs AS run
    WHERE run.id = ANY(@runs::uuid[]) AND run.state = 'running'
        AND EXISTS (SELECT FROM run_units AS unit WHERE unit.run_id = run.id AND unit.state = 'queued')
)
SELECT ranked.id
FROM (SELECT open.*, row_number() OVER (PARTITION BY open.project_id ORDER BY open.since, open.id) AS place FROM open) AS ranked
-- two unnests in one select list go row by row together (sqlc knows no unnest of two arrays)
JOIN (SELECT unnest(@projects::uuid[]) AS project_id, unnest(@free::bigint[]) AS free) AS quota
    ON quota.project_id = ranked.project_id
WHERE ranked.place <= quota.free
ORDER BY ranked.since, ranked.id;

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
       count(*) FILTER (WHERE source = 'replayed') AS reused,
       (SELECT runs.full_of_day FROM runs WHERE runs.id = @run_id)::boolean AS full_of_day,
       count(*) FILTER (WHERE outcome = 'red' AND assignment_id IN
           (SELECT assignments.id FROM assignments WHERE assignments.run_id = @run_id AND assignments.timed_out)) AS timed_out
FROM run_units WHERE run_units.run_id = @run_id;

-- name: ListUnitHistories :many
-- What the units of a run's recipe did before (B124): the median of the last executed attempts'
-- durations in microseconds, -1 without any, and whether an attempt is red in the newest earlier run of the run's
-- line that executed a unit, or, without a line or such a run, in the newest earlier run of the
-- recipe that did.
WITH of_line AS (
    SELECT earlier.id AS run_id FROM runs AS earlier
    WHERE earlier.project_id = @project_id AND earlier.recipe = @recipe AND earlier.line = sqlc.narg('line')::text
        AND earlier.id < @run_id
        AND EXISTS (
            SELECT FROM run_units AS done
            WHERE done.run_id = earlier.id AND done.state = 'decided' AND done.source = 'executed'
        )
    ORDER BY earlier.id DESC
    LIMIT 1
), newest AS (
    SELECT of_line.run_id FROM of_line
    UNION ALL
    (
        SELECT executed.run_id FROM run_units AS executed
        WHERE executed.project_id = @project_id AND executed.recipe = @recipe
            AND executed.state = 'decided' AND executed.source = 'executed'
            AND executed.run_id < @run_id
            AND NOT EXISTS (SELECT FROM of_line)
        ORDER BY executed.run_id DESC
        LIMIT 1
    )
)
SELECT
    named.unit::text AS unit,
    coalesce((
        SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY last.duration_ms * 1000)
        FROM (
            SELECT past.duration_ms FROM run_units AS past
            WHERE past.project_id = @project_id AND past.recipe = @recipe AND past.unit = named.unit
                AND past.state = 'decided' AND past.source = 'executed'
            ORDER BY past.decided_at DESC
            LIMIT @attempts
        ) AS last
    ), -1)::bigint AS median_us,
    EXISTS (
        SELECT FROM run_units AS red, newest
        WHERE red.run_id = newest.run_id AND red.unit = named.unit AND red.outcome = 'red'
    ) AS failed
FROM unnest(@units::text[]) AS named (unit);
