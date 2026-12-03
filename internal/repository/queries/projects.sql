-- name: InsertProject :one
INSERT INTO projects (name, image, origin_url, created_by, updated_by)
VALUES (@name, @image, @origin_url, @actor, @actor)
RETURNING *;

-- name: UpdateProject :one
UPDATE projects SET image = @image, origin_url = @origin_url, updated_by = @actor, updated_at = now()
WHERE id = @id
RETURNING *;

-- name: LockProjectByName :one
SELECT * FROM projects WHERE name = @name FOR UPDATE;

-- name: GetProjectByName :one
SELECT * FROM projects WHERE name = @name;

-- name: ListProjectsByIDs :many
SELECT * FROM projects WHERE id = ANY(@ids::uuid[]);

-- name: DeleteRecipes :exec
DELETE FROM recipes WHERE project_id = @project_id;

-- name: InsertRecipes :copyfrom
INSERT INTO recipes (project_id, name, position, command, timeout_seconds, kind)
VALUES (@project_id, @name, @position, @command, @timeout_seconds, @kind);

-- name: ListRecipesByProjectIDs :many
SELECT * FROM recipes WHERE project_id = ANY(@project_ids::uuid[]) ORDER BY project_id, position;

-- name: ShareProjectByName :one
-- Holds the project against an update until the transaction ends, so a run copies an image and
-- recipes of one version of the project (B61).
SELECT * FROM projects WHERE name = @name FOR SHARE;
