-- name: InsertProject :one
INSERT INTO projects (name, image, origin_url, default_branch, protected_branches, warm_recipes, created_by, updated_by)
VALUES (@name, @image, @origin_url, @default_branch, @protected_branches, @warm_recipes, @actor, @actor)
RETURNING *;

-- name: UpdateProject :one
UPDATE projects SET image = @image, origin_url = @origin_url, default_branch = @default_branch,
    protected_branches = @protected_branches, warm_recipes = @warm_recipes, maximum_running = @maximum_running,
    origin_generation = @origin_generation, origin_url_generation = @origin_url_generation,
    origin_credential = @origin_credential, origin_credential_set_at = @origin_credential_set_at,
    origin_credential_cleared_at = @origin_credential_cleared_at, origin_credential_cleared_reason = @origin_credential_cleared_reason,
    origin_webhook_secret = @origin_webhook_secret, origin_webhook_secret_rotated_at = @origin_webhook_secret_rotated_at,
    origin_webhook_secret_former = @origin_webhook_secret_former, origin_webhook_secret_former_until = @origin_webhook_secret_former_until,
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
INSERT INTO recipes (project_id, name, position, command, units, parts, timeout_seconds, kind)
VALUES (@project_id, @name, @position, @command, @units, @parts, @timeout_seconds, @kind);

-- name: ListRecipesByProjectIDs :many
SELECT * FROM recipes WHERE project_id = ANY(@project_ids::uuid[]) ORDER BY project_id, position;

-- name: ShareProjectByName :one
-- Holds the project against an update until the transaction ends, so a run copies an image and
-- recipes of one version of the project (B61).
SELECT * FROM projects WHERE name = @name FOR SHARE;

-- name: GetProjectByID :one
SELECT * FROM projects WHERE id = @id;

-- name: ListProjectImages :many
-- One page of the pool's targets (B91), after the id the former page ended at: of each project its
-- image, every one a part of its recipes names (B135), and those its open runs and their parts
-- copied, so a run's
-- former image stays a target while the run needs it (B143). Each once and sorted: an unchanged
-- read is an unchanged list.
SELECT projects.id, projects.name, ARRAY(
    SELECT projects.image
    UNION
    SELECT part->>'image' FROM recipes, jsonb_array_elements(
        -- anything but a list reads as no parts: one damaged row must not end every project's read
        CASE WHEN jsonb_typeof(recipes.parts) = 'array' THEN recipes.parts ELSE '[]'::jsonb END
    ) AS part
    WHERE recipes.project_id = projects.id AND part->>'image' <> ''
    UNION
    SELECT runs.image FROM runs WHERE runs.project_id = projects.id AND runs.state IN ('waiting', 'queued', 'running')
    UNION
    -- a split run that waits has no part runs yet: its parts' images stand in its copied recipe
    SELECT copied->>'image' FROM runs, jsonb_array_elements(
        CASE WHEN jsonb_typeof(runs.parts) = 'array' THEN runs.parts ELSE '[]'::jsonb END
    ) AS copied
    WHERE runs.project_id = projects.id AND runs.state IN ('waiting', 'queued', 'running') AND copied->>'image' <> ''
    ORDER BY 1
)::text[] AS images
FROM projects
WHERE projects.id > @after
ORDER BY projects.id
LIMIT @page_size;

-- name: ListMirroredProjectIDs :many
-- One page of the projects whose origin the server mirrors (B110): an https origin, its scheme in
-- any case as model.MirroredOrigin parses it, with its default branch, after the id the former
-- page ended at.
SELECT id FROM projects
WHERE origin_url ILIKE 'https://%' AND default_branch IS NOT NULL AND id > @after
ORDER BY id
LIMIT @page_size;

-- name: ListSealedOriginSecrets :many
-- One sealed origin secret per key ID in use (B116), a former webhook secret only while it is
-- valid, and a current value before a former one of the same key: the start opens each, so a
-- SEAL_KEYS that lost a key a current value needs, or holds another key under its ID, refuses the
-- start; a key only former secrets name is degraded, not needed.
SELECT DISTINCT ON (key_id) key_id::text AS key_id, id, origin_url, webhook::boolean AS webhook, former::boolean AS former, value::text AS value FROM (
    SELECT split_part(origin_credential, '.', 2) AS key_id, id, origin_url, false AS webhook, false AS former, origin_credential AS value
    FROM projects WHERE origin_credential IS NOT NULL
    UNION ALL
    SELECT split_part(origin_webhook_secret, '.', 2), id, origin_url, true, false, origin_webhook_secret
    FROM projects WHERE origin_webhook_secret IS NOT NULL
    UNION ALL
    SELECT split_part(origin_webhook_secret_former, '.', 2), id, origin_url, true, true, origin_webhook_secret_former
    FROM projects WHERE origin_webhook_secret_former IS NOT NULL AND origin_webhook_secret_former_until > now()
) AS sealed
ORDER BY key_id, former, id
LIMIT @row_limit; -- one row per key ID: a ring holds a handful of keys

-- name: ListProjectLimits :many
-- One page of the projects that bound their runs executing at once (B139), after the id the former
-- page ended at.
SELECT id, maximum_running::bigint AS maximum_running FROM projects
WHERE maximum_running IS NOT NULL AND id > @after
ORDER BY id
LIMIT @page_size;
