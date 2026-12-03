-- name: InsertRun :one
INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, push_token_hash, requested_by, queued_at)
VALUES (@project_id, @recipe, @command, @timeout_seconds, @kind, @image, @state, @commit_hash, @push_token_hash, @requested_by,
        CASE WHEN @state::text = 'queued' THEN now() END)
RETURNING id;

-- name: ListRunsByIDs :many
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id = ANY(@ids::uuid[]);

-- name: GetRun :one
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id = @id;

-- name: MoveRun :execrows
-- One guarded statement per transition (design B62): it writes only while the run is still in
-- the state its move was decided on, so of a cancel and a start that race exactly one wins and a
-- terminal state never changes. The time of the state it enters is the database's; the stages a
-- run passed before it (B8) travel with the transition, never in a statement of their own (B5).
UPDATE runs SET
    state = @state, verdict = @verdict, commit_hash = @commit_hash, tree_hash = @tree_hash,
    exit_code = @exit_code, summary = @summary, cancelled_by = @cancelled_by, image_digest = @image_digest,
    push_began_at = @push_began_at, push_received_at = @push_received_at, pack_bytes = @pack_bytes, pack_objects = @pack_objects,
    slot_granted_at = @slot_granted_at, checkout_began_at = @checkout_began_at, checkout_ended_at = @checkout_ended_at,
    checkout_files = @checkout_files, checkout_bytes = @checkout_bytes, sandbox_prepared_at = @sandbox_prepared_at,
    image_ready_at = @image_ready_at, network_created_at = @network_created_at, container_created_at = @container_created_at,
    sandbox_created_at = @sandbox_created_at,
    command_started_at = @command_started_at, command_ended_at = @command_ended_at, sandbox_removed_at = @sandbox_removed_at,
    log_bytes = @log_bytes, server_version = @server_version,
    queued_at = CASE WHEN @state::text = 'queued' THEN now() ELSE queued_at END,
    started_at = CASE WHEN @state::text = 'running' THEN now() ELSE started_at END,
    finished_at = CASE WHEN @state::text = 'finished' THEN now() ELSE finished_at END,
    cancelled_at = CASE WHEN @state::text = 'cancelled' THEN now() ELSE cancelled_at END
WHERE id = @id AND state = @expected_state;

-- name: GetRunPushTokenHash :one
SELECT push_token_hash FROM runs WHERE id = @id;

-- name: ListRunsInStates :many
-- The open runs the dispatcher reconciles at startup and reads again on a resync (design B66),
-- oldest first, one page after the run (after_created_at, after_id).
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.state = ANY(@states::text[]) AND (runs.created_at, runs.id) > (@after_created_at::timestamptz, @after_id::uuid)
ORDER BY runs.created_at, runs.id
LIMIT @maximum;

-- name: ListRunsForFigures :many
-- What the live figures are rebuilt from (internal/service/figures.go): the open runs, the runs
-- that ended since @ended_since, and those that got their slot since @slot_since; a page in id
-- order after the run @after_id, read in one snapshot (RunRepository.ForFigures).
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id > @after_id::uuid
  AND (runs.state IN ('waiting', 'queued', 'running')
       OR runs.finished_at >= @ended_since::timestamptz
       OR runs.cancelled_at >= @ended_since::timestamptz
       OR runs.slot_granted_at >= @slot_since::timestamptz)
ORDER BY runs.id
LIMIT @maximum;

-- name: RecordCancelledRunStages :execrows
-- The stages a cancelled run's execution passed before it stopped (B8): only the measurements,
-- and only while the run is cancelled, so no state ever changes (B62); a stage known already stays,
-- and a write that adds nothing touches no row. The casts type the parameters the WHERE reads alone.
UPDATE runs SET
    slot_granted_at = COALESCE(slot_granted_at, sqlc.narg(slot_granted_at)),
    checkout_began_at = COALESCE(checkout_began_at, sqlc.narg(checkout_began_at)),
    checkout_ended_at = COALESCE(checkout_ended_at, sqlc.narg(checkout_ended_at)),
    checkout_files = COALESCE(checkout_files, sqlc.narg(checkout_files)),
    checkout_bytes = COALESCE(checkout_bytes, sqlc.narg(checkout_bytes)),
    sandbox_prepared_at = COALESCE(sandbox_prepared_at, sqlc.narg(sandbox_prepared_at)),
    image_ready_at = COALESCE(image_ready_at, sqlc.narg(image_ready_at)),
    network_created_at = COALESCE(network_created_at, sqlc.narg(network_created_at)),
    container_created_at = COALESCE(container_created_at, sqlc.narg(container_created_at)),
    sandbox_created_at = COALESCE(sandbox_created_at, sqlc.narg(sandbox_created_at)),
    command_started_at = COALESCE(command_started_at, sqlc.narg(command_started_at)),
    command_ended_at = COALESCE(command_ended_at, sqlc.narg(command_ended_at)),
    sandbox_removed_at = COALESCE(sandbox_removed_at, sqlc.narg(sandbox_removed_at)),
    log_bytes = COALESCE(log_bytes, sqlc.narg(log_bytes))
WHERE id = @id AND state = 'cancelled'
  AND (slot_granted_at IS NULL AND sqlc.narg(slot_granted_at)::timestamptz IS NOT NULL
    OR checkout_began_at IS NULL AND sqlc.narg(checkout_began_at)::timestamptz IS NOT NULL
    OR checkout_ended_at IS NULL AND sqlc.narg(checkout_ended_at)::timestamptz IS NOT NULL
    OR checkout_files IS NULL AND sqlc.narg(checkout_files)::bigint IS NOT NULL
    OR checkout_bytes IS NULL AND sqlc.narg(checkout_bytes)::bigint IS NOT NULL
    OR sandbox_prepared_at IS NULL AND sqlc.narg(sandbox_prepared_at)::timestamptz IS NOT NULL
    OR image_ready_at IS NULL AND sqlc.narg(image_ready_at)::timestamptz IS NOT NULL
    OR network_created_at IS NULL AND sqlc.narg(network_created_at)::timestamptz IS NOT NULL
    OR container_created_at IS NULL AND sqlc.narg(container_created_at)::timestamptz IS NOT NULL
    OR sandbox_created_at IS NULL AND sqlc.narg(sandbox_created_at)::timestamptz IS NOT NULL
    OR command_started_at IS NULL AND sqlc.narg(command_started_at)::timestamptz IS NOT NULL
    OR command_ended_at IS NULL AND sqlc.narg(command_ended_at)::timestamptz IS NOT NULL
    OR sandbox_removed_at IS NULL AND sqlc.narg(sandbox_removed_at)::timestamptz IS NOT NULL
    OR log_bytes IS NULL AND sqlc.narg(log_bytes)::bigint IS NOT NULL);
