-- name: InsertRun :one
INSERT INTO runs (project_id, recipe, state, commit_hash, push_token_hash, requested_by, queued_at)
VALUES (@project_id, @recipe, @state, @commit_hash, @push_token_hash, @requested_by,
        CASE WHEN @state::text = 'queued' THEN now() END)
RETURNING id;

-- name: ListRunsByIDs :many
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id = ANY(@ids::uuid[]);

-- name: LockRun :one
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id = @id
FOR UPDATE OF runs;

-- name: SaveRun :exec
-- Writes a locked run's move; the time of the state it enters is the database's.
UPDATE runs SET
    state = @state, verdict = @verdict, commit_hash = @commit_hash, tree_hash = @tree_hash,
    exit_code = @exit_code, summary = @summary, cancelled_by = @cancelled_by,
    queued_at = CASE WHEN @state::text = 'queued' THEN now() ELSE queued_at END,
    started_at = CASE WHEN @state::text = 'running' THEN now() ELSE started_at END,
    finished_at = CASE WHEN @state::text = 'finished' THEN now() ELSE finished_at END,
    cancelled_at = CASE WHEN @state::text = 'cancelled' THEN now() ELSE cancelled_at END
WHERE id = @id;
