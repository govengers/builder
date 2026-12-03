-- name: InsertRun :one
INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, push_token_hash, requested_by, fresh, queued_at)
VALUES (@project_id, @recipe, @command, @timeout_seconds, @kind, @image, @state, @commit_hash, @push_token_hash, @requested_by, @fresh,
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
-- terminal state never changes. The time of the state it enters is the database's.
UPDATE runs SET
    state = @state, verdict = @verdict, commit_hash = @commit_hash, tree_hash = @tree_hash,
    exit_code = @exit_code, summary = @summary, cancelled_by = @cancelled_by, image_digest = @image_digest,
    answered_from = @answered_from, saved_seconds = @saved_seconds,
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

-- name: NewestJudgedRun :one
-- The newest executed run of the key of design B74 that the recipe judged (green or red; errored
-- is the infrastructure's), finished since not_before: the one read that answers a run from the
-- record, on the index runs_answer. Only a green one answers.
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.project_id = @project_id AND runs.tree_hash = @tree_hash AND runs.image_digest = @image_digest
  AND runs.state = 'finished' AND runs.verdict IN ('green', 'red') AND runs.answered_from IS NULL
  AND runs.command = @command::text[] AND runs.kind = @kind AND runs.timeout_seconds = @timeout_seconds
  AND runs.finished_at >= @not_before
ORDER BY runs.finished_at DESC
LIMIT 1;
