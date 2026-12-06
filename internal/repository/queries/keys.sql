-- name: InsertAPIKey :one
-- The key's id is its creator's when it chose one (a client id, D18), else the database's.
INSERT INTO api_keys (id, name, role, key_hash, created_by)
VALUES (coalesce(sqlc.narg(id)::uuid, uuidv7()), @name, @role, @key_hash, @created_by)
RETURNING *;

-- name: InsertBootstrapAPIKey :execrows
-- The first admin key, only while no active admin key exists (AUTH-008); a key that exists
-- already, revoked or not, is never inserted again.
INSERT INTO api_keys (name, role, key_hash)
SELECT @name, 'admin', @key_hash
WHERE NOT EXISTS (SELECT 1 FROM api_keys WHERE role = 'admin' AND revoked_at IS NULL)
ON CONFLICT (key_hash) DO NOTHING;

-- name: CountActiveAdminKeys :one
SELECT count(*) FROM api_keys WHERE role = 'admin' AND revoked_at IS NULL;

-- name: LockActiveAdminKeys :one
-- Locks every active admin key and counts them, so two revocations cannot both leave none.
-- In id order, so two revocations lock them in the same order and never deadlock.
SELECT count(*) FROM (
    SELECT id FROM api_keys WHERE role = 'admin' AND revoked_at IS NULL ORDER BY id FOR UPDATE
) AS admins;

-- name: GetActiveAPIKeyByHash :one
SELECT *
FROM api_keys WHERE key_hash = @key_hash AND revoked_at IS NULL;

-- name: GetActiveAPIKeyByID :one
SELECT *
FROM api_keys WHERE id = @id AND revoked_at IS NULL;

-- name: ShareActiveAPIKey :one
-- Holds the acting key of a write against its revocation until the write commits: a revocation
-- that committed first leaves no row, one that comes later waits for the write.
SELECT id FROM api_keys WHERE id = @id AND revoked_at IS NULL FOR SHARE;

-- name: LockAPIKey :one
SELECT *
FROM api_keys WHERE id = @id FOR UPDATE;

-- name: RevokeAPIKey :one
UPDATE api_keys SET revoked_at = now(), revoked_by = @revoked_by
WHERE id = @id AND revoked_at IS NULL
RETURNING *;

-- name: ListAPIKeys :many
SELECT *
FROM api_keys ORDER BY created_at DESC, id DESC LIMIT 1000;

-- name: SwapWriteKind :one
-- The kind of the writes this transaction made so far ('' for none), set to kind from now on; a
-- setting local to the transaction, so a batch's calls see each other's and nothing outlives it.
WITH previous AS (SELECT coalesce(current_setting('builder.write_kind', true), '') AS kind)
SELECT previous.kind::text AS previous, set_config('builder.write_kind', @kind::text, true) AS current FROM previous;

-- name: GetAPIKey :one
SELECT *
FROM api_keys WHERE id = @id;

-- name: SetAPIKeyCacheWriter :one
-- Sets whether the key's green runs write the overlay caches (design B94), on an active key only.
UPDATE api_keys SET cache_writer = @cache_writer
WHERE id = @id AND revoked_at IS NULL
RETURNING *;

-- name: GetAPIKeyCacheWriter :one
-- Whether the key's green runs write the overlay caches now (design B94); false for a revoked key.
SELECT coalesce((SELECT cache_writer FROM api_keys WHERE id = @id AND revoked_at IS NULL), false)::boolean;
