-- name: InsertProject :one
INSERT INTO projects (name, image, origin_url, default_branch, protected_branches, warm_recipes, created_by, updated_by)
VALUES (@name, @image, @origin_url, @default_branch, @protected_branches, @warm_recipes, @actor, @actor)
RETURNING *;

-- name: UpdateProject :one
UPDATE projects SET image = @image, origin_url = @origin_url, default_branch = @default_branch,
    protected_branches = @protected_branches, warm_recipes = @warm_recipes,
    origin_generation = @origin_generation, origin_url_generation = @origin_url_generation,
    updated_by = @actor, updated_at = now()
WHERE id = @id
RETURNING *;

-- name: GetProjectOriginGeneration :one
SELECT origin_generation FROM projects WHERE id = @id;

-- name: GetProjectOriginGenerationSettled :one
SELECT origin_generation FROM projects WHERE id = @id FOR SHARE;

-- name: LockProjectByName :one
SELECT * FROM projects WHERE name = @name FOR UPDATE;

-- name: GetProjectByName :one
SELECT * FROM projects WHERE name = @name;

-- name: ListProjectsByIDs :many
SELECT * FROM projects WHERE id = ANY(@ids::uuid[]);

-- name: DeleteRecipes :exec
DELETE FROM recipes WHERE project_id = @project_id;

-- name: InsertRecipes :copyfrom
INSERT INTO recipes (project_id, name, position, command, units, timeout_seconds, kind)
VALUES (@project_id, @name, @position, @command, @units, @timeout_seconds, @kind);

-- name: ListRecipesByProjectIDs :many
SELECT * FROM recipes WHERE project_id = ANY(@project_ids::uuid[]) ORDER BY project_id, position;

-- name: ShareProjectByName :one
-- Holds the project against an update until the transaction ends, so a run copies an image and
-- recipes of one version of the project (B61).
SELECT * FROM projects WHERE name = @name FOR SHARE;

-- name: GetProjectByID :one
SELECT * FROM projects WHERE id = @id;

-- name: ListMirroredProjectIDs :many
-- One page of the projects whose origin the server mirrors (B110): an https origin, its scheme in
-- any case as model.MirroredOrigin parses it, with its default branch, after the id the former
-- page ended at.
SELECT id FROM projects
WHERE origin_url ILIKE 'https://%' AND default_branch IS NOT NULL AND id > @after
ORDER BY id
LIMIT @page_size;
