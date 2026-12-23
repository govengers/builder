-- name: LockRunForBlobs :one
-- Holds the run against another upload of its own, so two cannot both fit under its bound (B144);
-- a key lock only, so nothing that moves the run waits for more than this insert.
SELECT id FROM runs WHERE id = @id FOR NO KEY UPDATE;

-- name: GetRunBlobBytes :one
-- The bytes the run's files hold, the one of this name left out: it is being replaced.
SELECT coalesce(sum(bytes), 0)::bigint AS bytes FROM run_blobs WHERE run_id = @run_id AND name <> @name;

-- name: PutRunBlob :exec
INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
VALUES (@run_id, @name, @sha256, @bytes, @executable, @transient)
ON CONFLICT (run_id, name) DO UPDATE
SET sha256 = excluded.sha256, bytes = excluded.bytes, executable = excluded.executable, transient = excluded.transient;

-- name: GetRunBlobSize :one
-- The size of a file of the run by its hash; no row when the run has none of it.
SELECT bytes FROM run_blobs WHERE run_id = @run_id AND sha256 = @sha256 LIMIT 1;

-- name: CopyRunBlobs :exec
-- A run answered from the record has its source's files (B144), but what only its build needed.
INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
SELECT @run_id, name, sha256, bytes, executable, transient FROM run_blobs
WHERE run_blobs.run_id = @source_run_id AND NOT transient
ON CONFLICT (run_id, name) DO NOTHING;

-- name: DeleteRunBlobs :exec
-- The files of runs whose files housekeeping takes (B75).
DELETE FROM run_blobs WHERE run_id = ANY(@ids::uuid[]);

-- name: DeleteEndedTransientRunBlobs :execrows
DELETE FROM run_blobs WHERE transient AND run_id IN (
    SELECT runs.id FROM runs WHERE runs.state IN ('finished', 'cancelled')
      AND runs.id IN (SELECT named.run_id FROM run_blobs AS named WHERE named.transient)
);

-- name: ListNamedBlobs :many
-- Which of these hashes a run of the project still names.
SELECT DISTINCT run_blobs.sha256 FROM run_blobs JOIN runs ON runs.id = run_blobs.run_id
WHERE runs.project_id = @project_id AND run_blobs.sha256 = ANY(@hashes::text[]);
