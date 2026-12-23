-- name: ListRollupFacts :many
-- The facts of one day of the server's TIME_ZONE (B118): the UTC partitions it spans, then its
-- instants; per project and recipe in order, as the fix loops read them; a page after the fact
-- (after_project_id, after_recipe, after_finished_at, after_run_id).
SELECT run_id, finished_at, project_id, project, recipe, verdict, replayed, saved_seconds, verdict_milliseconds,
    request_milliseconds, push_milliseconds, intake_milliseconds, queue_milliseconds, slot_milliseconds,
    checkout_milliseconds, prepare_milliseconds, image_milliseconds, network_milliseconds, container_milliseconds,
    events_milliseconds, start_milliseconds, launch_milliseconds, command_milliseconds, remove_milliseconds,
    assign_milliseconds, deliver_milliseconds, report_milliseconds, record_milliseconds, parent_run
FROM run_facts
WHERE finished_on BETWEEN @first_utc_day::date AND @last_utc_day::date
  AND finished_at >= @day_starts::timestamptz AND finished_at < @day_ends::timestamptz
  AND (project_id, recipe, finished_at, run_id)
      > (@after_project_id::uuid, @after_recipe::text, @after_finished_at::timestamptz, @after_run_id::uuid)
ORDER BY project_id, recipe, finished_at, run_id
LIMIT @maximum;

-- name: ListLoopStatesBefore :many
-- The fix loops' state of each project and recipe at the end of the latest day before day that
-- changed it (B118), a page in order of project and recipe after (after_project_id, after_recipe).
SELECT DISTINCT ON (project_id, recipe) project_id, project, recipe, open_since
FROM run_rollup_states
WHERE day < @day::date AND (project_id, recipe) > (@after_project_id::uuid, @after_recipe::text)
ORDER BY project_id, recipe, day DESC
LIMIT @maximum;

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
-- The fix loops' states of the days past the retention, a bounded batch. Each recipe keeps its
-- latest state before the cutoff: a retained day computed again starts from it; only the states a
-- later one before the cutoff replaced go.
DELETE FROM run_rollup_states WHERE ctid IN (
    SELECT s.ctid FROM run_rollup_states s
    WHERE s.day < @day::date
      AND EXISTS (
          SELECT FROM run_rollup_states later
          WHERE later.project_id = s.project_id AND later.recipe = s.recipe AND later.day > s.day AND later.day < @day::date
      )
    LIMIT 10000
);

-- name: MarkRollupDaysDirty :exec
-- The UTC days whose facts changed, in the transaction of the change (B118): marked anew when
-- they were marked already, so a pass that read the earlier mark does not clear them.
INSERT INTO run_rollup_dirty_days (utc_day) SELECT unnest(@utc_days::date[])
ON CONFLICT (utc_day) DO UPDATE SET marked_at = clock_timestamp();

-- name: ListRollupDirtyDays :many
-- The days marked, oldest first; few: each pass clears what it computed.
SELECT utc_day, marked_at FROM run_rollup_dirty_days ORDER BY utc_day LIMIT 10000;

-- name: ClearRollupDirtyDay :exec
-- A mark the pass read, cleared in the transaction that replaced the last day it overlaps.
DELETE FROM run_rollup_dirty_days WHERE utc_day = @utc_day::date AND marked_at = @marked_at::timestamptz;
