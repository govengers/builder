-- name: ListRollupFacts :many
-- The facts of one day of the server's TIME_ZONE (B118): the UTC partitions it spans, then its
-- instants; per project and recipe in order, as the fix loops read them. A day holds a bounded
-- number of runs; the limit is a guard, past it the rollup fails rather than read without end.
SELECT run_id, finished_at, project_id, project, recipe, verdict, replayed, saved_seconds, verdict_milliseconds,
    request_milliseconds, push_milliseconds, intake_milliseconds, queue_milliseconds, slot_milliseconds,
    checkout_milliseconds, prepare_milliseconds, image_milliseconds, network_milliseconds, container_milliseconds,
    events_milliseconds, start_milliseconds, launch_milliseconds, command_milliseconds, remove_milliseconds,
    assign_milliseconds, deliver_milliseconds, report_milliseconds, record_milliseconds
FROM run_facts
WHERE finished_on BETWEEN @first_utc_day::date AND @last_utc_day::date
  AND finished_at >= @day_starts::timestamptz AND finished_at < @day_ends::timestamptz
ORDER BY project_id, recipe, finished_at, run_id
LIMIT @maximum;

-- name: ListLoopStatesBefore :many
-- The fix loops' state of each project and recipe at the end of the latest day before day that
-- changed it (B118).
SELECT DISTINCT ON (project_id, recipe) project_id, project, recipe, open_since
FROM run_rollup_states
WHERE day < @day::date
ORDER BY project_id, recipe, day DESC
LIMIT 10000;

-- name: DeleteRollupsOfDay :exec
DELETE FROM run_rollups WHERE day = @day::date;

-- name: DeleteLoopStatesOfDay :exec
DELETE FROM run_rollup_states WHERE day = @day::date;

-- name: InsertRollup :batchexec
INSERT INTO run_rollups (
    day, project_id, project, runs, green, red, errored, replayed, saved_seconds, time_to_verdict_median_ms,
    time_to_verdict_p90_ms, stages, fix_loops, fix_loop_seconds, fix_loop_median_seconds, abandoned_loops
) VALUES (
    @day, @project_id, @project, @runs, @green, @red, @errored, @replayed, @saved_seconds, @time_to_verdict_median_ms,
    @time_to_verdict_p90_ms, @stages, @fix_loops, @fix_loop_seconds, @fix_loop_median_seconds, @abandoned_loops
);

-- name: InsertLoopState :batchexec
INSERT INTO run_rollup_states (day, project_id, project, recipe, open_since) VALUES (@day, @project_id, @project, @recipe, @open_since);

-- name: GetRollupsThrough :one
SELECT day, time_zone FROM run_rollups_through WHERE id;

-- name: SetRollupsThrough :exec
INSERT INTO run_rollups_through (id, day, time_zone) VALUES (true, @day, @time_zone)
ON CONFLICT (id) DO UPDATE SET day = EXCLUDED.day, time_zone = EXCLUDED.time_zone;

-- name: ListRollupsOfEveryProject :many
-- The Insights read of every project (B118): the rows of the days from first to last.
SELECT day, project_id, project, runs, green, red, errored, replayed, saved_seconds, time_to_verdict_median_ms,
    time_to_verdict_p90_ms, stages, fix_loops, fix_loop_seconds, fix_loop_median_seconds, abandoned_loops
FROM run_rollups
WHERE project_id = '00000000-0000-0000-0000-000000000000'::uuid AND day BETWEEN @first_day::date AND @last_day::date
ORDER BY day
LIMIT 400;

-- name: ListRollupsOfProject :many
-- The Insights read of one project by its name, which never changes (B60).
SELECT day, project_id, project, runs, green, red, errored, replayed, saved_seconds, time_to_verdict_median_ms,
    time_to_verdict_p90_ms, stages, fix_loops, fix_loop_seconds, fix_loop_median_seconds, abandoned_loops
FROM run_rollups
WHERE project = @project::text AND day BETWEEN @first_day::date AND @last_day::date
ORDER BY day
LIMIT 400;

-- name: DeleteRollupsBefore :execrows
-- The rollups of the days past the retention (FACT_RETENTION_DAYS), a bounded batch.
DELETE FROM run_rollups WHERE ctid IN (SELECT ctid FROM run_rollups WHERE day < @day::date LIMIT 10000);

-- name: DeleteLoopStatesBefore :execrows
-- The fix loops' states of the days past the retention, a bounded batch; a state of a loop still
-- open is kept: the latest of each project and recipe stays, so a later day still starts from it.
DELETE FROM run_rollup_states WHERE ctid IN (
    SELECT s.ctid FROM run_rollup_states s
    WHERE s.day < @day::date
      AND EXISTS (SELECT FROM run_rollup_states later WHERE later.project_id = s.project_id AND later.recipe = s.recipe AND later.day > s.day)
    LIMIT 10000
);
