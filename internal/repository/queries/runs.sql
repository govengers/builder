-- name: InsertRun :one
-- A run with a ref is queued at its request, after its tree was counted (design B92): its
-- queued_at is the clock's at the insert, so the count's time lies between created_at, the
-- transaction's start, and queued_at.
INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, push_token_hash, requested_by, queued_at,
                  tree_files, tree_bytes, tree_submodules)
VALUES (@project_id, @recipe, @command, @timeout_seconds, @kind, @image, @state, @commit_hash, @push_token_hash, @requested_by,
        CASE WHEN @state::text = 'queued' THEN clock_timestamp() END,
        sqlc.narg(tree_files), sqlc.narg(tree_bytes), sqlc.narg(tree_submodules))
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
    tree_files = sqlc.narg(tree_files), tree_bytes = sqlc.narg(tree_bytes), tree_submodules = sqlc.narg(tree_submodules),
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

-- name: GetTreeTotals :one
-- The totals of a tree of the project, from any run that counted it (design B92): equal trees
-- have equal totals, so the run of a base that is pruned or forgotten is not needed.
SELECT tree_files::bigint AS files, tree_bytes::bigint AS bytes, tree_submodules::bigint AS submodules
FROM runs
WHERE project_id = @project_id AND tree_hash = @tree_hash AND tree_files IS NOT NULL
LIMIT 1;
