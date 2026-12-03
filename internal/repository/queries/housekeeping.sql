-- name: LockPrunableRuns :many
-- The oldest runs whose files housekeeping may take (design B75): ended before ended_before and
-- not taken yet, oldest end first, locked against a second pass. A run whose commit an open run
-- of its project will check out keeps its ref, so it waits for a later pass whole.
SELECT runs.id FROM runs
WHERE runs.files_pruned_at IS NULL AND runs.state IN ('finished', 'cancelled')
  AND coalesce(runs.finished_at, runs.cancelled_at) < @ended_before::timestamptz
  AND NOT EXISTS (
      SELECT FROM runs AS open
      WHERE open.state IN ('waiting', 'queued', 'running') AND open.project_id = runs.project_id AND open.commit_hash = runs.commit_hash
  )
ORDER BY coalesce(runs.finished_at, runs.cancelled_at), runs.id
LIMIT @maximum
FOR UPDATE OF runs SKIP LOCKED;

-- name: MarkRunFilesPruned :many
-- Marks the locked runs before any of their files goes (B75); a run marked already is left out.
UPDATE runs SET files_pruned_at = now()
WHERE id = ANY(@ids::uuid[]) AND files_pruned_at IS NULL AND state IN ('finished', 'cancelled')
RETURNING id, project_id;

-- name: ListRunFiles :many
-- What housekeeping needs to know of the runs its listing of runs/ and of the refs found.
SELECT id, project_id, state, files_pruned_at FROM runs WHERE id = ANY(@ids::uuid[]);

-- name: ListProjectIDs :many
-- The projects of these ids that exist.
SELECT id FROM projects WHERE id = ANY(@ids::uuid[]);

-- name: GetOldestRetainedRunEnd :one
-- When the oldest run ended whose files are still kept; no row without one.
SELECT coalesce(finished_at, cancelled_at)::timestamptz AS ended_at FROM runs
WHERE files_pruned_at IS NULL AND state IN ('finished', 'cancelled')
ORDER BY coalesce(finished_at, cancelled_at)
LIMIT 1;
