-- name: InsertRunFact :batchexec
-- One fact per finished run (design B41), written after its verdict was committed; a fact that
-- exists already (a second replica, a catch-up) is kept as it is.
INSERT INTO run_facts (
    run_id, finished_on, finished_at, project_id, project, recipe, kind, requested_by, verdict, replayed, answered_from, saved_seconds,
    image_digest, server_version, request_milliseconds, push_milliseconds, intake_milliseconds, queue_milliseconds,
    slot_milliseconds, checkout_milliseconds, prepare_milliseconds, image_milliseconds, network_milliseconds,
    container_milliseconds, events_milliseconds, start_milliseconds, launch_milliseconds, command_milliseconds,
    remove_milliseconds, record_milliseconds, verdict_milliseconds, pack_bytes, pack_objects,
    checkout_files, checkout_bytes, log_bytes, assign_milliseconds, deliver_milliseconds, report_milliseconds, parent_run
) VALUES (
    @run_id, @finished_on, @finished_at, @project_id, @project, @recipe, @kind,
    @requested_by, @verdict, @replayed, @answered_from, @saved_seconds, @image_digest, @server_version, @request_milliseconds, @push_milliseconds,
    @intake_milliseconds, @queue_milliseconds, @slot_milliseconds, @checkout_milliseconds, @prepare_milliseconds,
    @image_milliseconds, @network_milliseconds, @container_milliseconds, @events_milliseconds, @start_milliseconds,
    @launch_milliseconds, @command_milliseconds, @remove_milliseconds, @record_milliseconds, @verdict_milliseconds,
    @pack_bytes, @pack_objects, @checkout_files, @checkout_bytes, @log_bytes, @assign_milliseconds, @deliver_milliseconds,
    @report_milliseconds, @parent_run
)
ON CONFLICT (finished_on, run_id) DO NOTHING;

-- name: ListRunsWithoutFacts :many
-- Finished runs since a time whose fact is missing: a server stopped between a verdict and its
-- fact, or a write that failed. A page at a time, oldest first, after the run (after_finished_at,
-- after_id) the previous page ended with.
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.state = 'finished' AND runs.finished_at >= @since::timestamptz
  AND (runs.finished_at, runs.id) > (@after_finished_at::timestamptz, @after_id::uuid)
  AND NOT EXISTS (
      SELECT FROM run_facts
      WHERE run_facts.run_id = runs.id AND run_facts.finished_on = (runs.finished_at AT TIME ZONE 'UTC')::date
  )
  -- A staged day counts as holding its facts: they are in its table, not attached yet, and those
  -- still missing are written once it is (FactRepository.Maintain).
  AND NOT EXISTS (SELECT FROM run_facts_staged WHERE run_facts_staged.day = (runs.finished_at AT TIME ZONE 'UTC')::date)
ORDER BY runs.finished_at, runs.id
LIMIT @maximum;

-- The day partitions' maintenance (00012, 00040) of one fact table, its parent: run_facts, and
-- the fact tables of B129 alike.

-- name: FactDaysDue :many
SELECT day::date FROM builder_facts_days_due(@parent::text, @days_ahead::integer, @first_day::date) AS day LIMIT 4000;

-- name: StageFactDay :exec
SELECT builder_facts_stage_day(@parent::text, @day::date);

-- name: SealFactDay :one
SELECT builder_facts_seal_day(@parent::text, @day::date, @seal_rows::integer)::boolean;

-- name: ValidateFactDay :exec
SELECT builder_facts_validate_day(@parent::text, @day::date);

-- name: CountDefaultFactDay :one
SELECT builder_facts_count_default(@parent::text, @day::date)::integer;

-- name: DrainFactDay :one
SELECT builder_facts_drain_day(@parent::text, @day::date, @batch_size::integer)::integer;

-- name: AttachFactDay :exec
SELECT builder_facts_attach_day(@parent::text, @day::date);

-- name: ExpiredFactPartitions :many
SELECT name::text FROM builder_facts_expired(@parent::text, @first_day::date, @maximum_drops::integer) AS name LIMIT 100;

-- name: DropFactPartition :exec
SELECT builder_facts_drop(@parent::text, @partition::text);

-- name: DeleteExpiredDefaultFacts :one
SELECT builder_facts_delete_expired(@parent::text, @first_day::date, @batch_size::integer)::integer;
