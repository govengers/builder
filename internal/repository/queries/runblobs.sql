-- name: ShareRunningAssignment :one
-- The assignment an upload writes for, while it still runs as that agent's with that fence (B144):
-- shared until the transaction ends, so it cannot settle under the row being written. After the
-- run's lock (LockRunForBlobs), the one lock order (B143).
SELECT id FROM assignments
WHERE id = @id AND run_id = @run_id AND agent_id = @agent_id AND fence = @fence AND state = 'assigned'
FOR SHARE;

-- name: LockRunForBlobs :one
-- Holds the running run against another upload of its own, so two cannot both fit under its bound
-- (B144); no key lock, so nothing that only refers to the run waits.
SELECT id FROM runs WHERE id = @id AND state = 'running' FOR NO KEY UPDATE;

-- name: GetRunBlobBytes :one
-- The bytes the run's files hold and their number, the one of this name left out: it is being
-- replaced.
SELECT coalesce(sum(bytes), 0)::bigint AS bytes, count(*) AS files FROM run_blobs WHERE run_id = @run_id AND name <> @name;

-- name: PutRunBlob :exec
INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
VALUES (@run_id, @name, @sha256, @bytes, @executable, @transient)
ON CONFLICT (run_id, name) DO UPDATE
SET sha256 = excluded.sha256, bytes = excluded.bytes, executable = excluded.executable, transient = excluded.transient;

-- name: GetRunBlobSize :one
-- The size of a file of the run by its hash, for the assignment an agent reads it for: no row when
-- the run has none of it, or the assignment or its run runs no longer as that agent's with that
-- fence, as for an upload (B144).
SELECT run_blobs.bytes FROM run_blobs
JOIN assignments ON assignments.run_id = run_blobs.run_id
JOIN runs ON runs.id = run_blobs.run_id
WHERE run_blobs.run_id = @run_id AND run_blobs.sha256 = @sha256
  AND assignments.id = @assignment_id AND assignments.agent_id = @agent_id AND assignments.fence = @fence
  AND assignments.state = 'assigned' AND runs.state = 'running'
LIMIT 1;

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
