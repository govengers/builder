-- name: LockPrunableRuns :many
-- The oldest runs whose files housekeeping may take (design B75): ended longer ago than the
-- retention by the database's clock, not taken yet, oldest end first, locked against a second
-- pass and against an answer that names one as its source (B74), which holds the row FOR SHARE:
-- such a row is skipped. A run whose commit an open run of its project will check out keeps its
-- ref, and a run that answered another within the retention keeps its log for that answer's
-- readers: both wait for a later pass whole. So does a part while its split run is open: the
-- closing part is still to be given its files (B140).
SELECT run_files.run_id FROM run_files JOIN runs ON runs.id = run_files.run_id
WHERE run_files.pruned_at IS NULL AND run_files.ended_at < now() - make_interval(secs => @retention_seconds::float8)
  AND NOT EXISTS (
      SELECT FROM runs AS open
      WHERE open.state IN ('waiting', 'queued', 'running') AND open.project_id = runs.project_id AND open.commit_hash = runs.commit_hash
  )
  AND NOT EXISTS (
      SELECT FROM runs AS split
      WHERE split.id = runs.parent_run AND split.state IN ('waiting', 'queued', 'running')
  )
  AND NOT EXISTS (
      SELECT FROM runs AS answered
      WHERE answered.answered_from = run_files.run_id
        AND answered.finished_at >= now() - make_interval(secs => @retention_seconds::float8)
  )
ORDER BY run_files.ended_at, run_files.run_id
LIMIT @maximum
FOR UPDATE OF run_files SKIP LOCKED;

-- name: MarkRunFilesPruned :many
-- Marks the locked runs before any of their files goes (B75); a run marked already is left out,
-- and so is one that answered another within the retention: this statement's snapshot follows the
-- locks, so an answer committed before them is seen, and one after them waits for this commit and
-- then finds its source marked (B74).
UPDATE run_files SET pruned_at = now()
WHERE run_id = ANY(@ids::uuid[]) AND pruned_at IS NULL
  AND NOT EXISTS (
      SELECT FROM runs AS answered
      WHERE answered.answered_from = run_files.run_id
        AND answered.finished_at >= now() - make_interval(secs => @retention_seconds::float8)
  )
RETURNING run_id, pruned_at;

-- name: ListRunFiles :many
-- What housekeeping needs to know of the runs its listing of runs/ and of the refs found. A
-- build's or a unit's directory is named by its assignment's id, and is its run's (B143).
SELECT runs.id, runs.project_id, runs.state, run_files.pruned_at AS files_pruned_at
FROM runs LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.id = ANY(@ids::uuid[])
UNION ALL
SELECT assignments.id, runs.project_id, runs.state, run_files.pruned_at AS files_pruned_at
FROM assignments JOIN runs ON runs.id = assignments.run_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE assignments.id = ANY(@ids::uuid[]) AND assignments.id <> assignments.run_id;

-- name: ListProjectIDs :many
-- The projects of these ids that exist.
SELECT id FROM projects WHERE id = ANY(@ids::uuid[]);

-- name: GetOldestRetainedRunAge :one
-- How long ago, by the database's clock, the oldest run ended whose files are still kept; no row
-- without one.
SELECT extract(epoch FROM now() - ended_at)::float8 AS age_seconds FROM run_files
WHERE pruned_at IS NULL
ORDER BY ended_at
LIMIT 1;

-- name: AnyRunFilesMissing :one
-- Whether a run ended without its row in run_files (B75).
SELECT EXISTS (
    SELECT FROM runs WHERE state IN ('finished', 'cancelled') AND NOT EXISTS (SELECT FROM run_files WHERE run_files.run_id = runs.id)
) AS missing;

-- name: BackfillRunFiles :one
-- Records the ends of the next ended runs without their row after after_id, in id order;
-- answers the last id read and how many it read and recorded (B75). Only runs still missing are
-- read, so every pass makes progress, wherever the last one stopped.
WITH batch AS (
    SELECT id, coalesce(finished_at, cancelled_at) AS ended_at FROM runs
    WHERE id > @after_id::uuid AND state IN ('finished', 'cancelled')
      AND NOT EXISTS (SELECT FROM run_files WHERE run_files.run_id = runs.id)
    ORDER BY id
    LIMIT @maximum
), inserted AS (
    INSERT INTO run_files (run_id, ended_at) SELECT id, ended_at FROM batch
    ON CONFLICT (run_id) DO NOTHING
    RETURNING run_id
)
SELECT coalesce((SELECT id FROM batch ORDER BY id DESC LIMIT 1), '00000000-0000-0000-0000-000000000000')::uuid AS last_id,
       (SELECT count(*) FROM batch) AS scanned,
       (SELECT count(*) FROM inserted) AS inserted;

-- name: SetLocalLockTimeout :exec
-- Bounds the waits for locks of the rest of the transaction.
SELECT set_config('lock_timeout', @timeout::text, true);

-- name: SetLocalStatementTimeout :exec
-- Bounds each statement of the rest of the transaction.
SELECT set_config('statement_timeout', @timeout::text, true);

-- name: LockRunFilesToSettle :many
-- The marks of these runs as committed: FOR SHARE waits for a transaction that is still writing
-- one, so an uncertain mark is read only once it committed or rolled back (B75).
SELECT run_id, pruned_at FROM run_files WHERE run_id = ANY(@ids::uuid[]) FOR SHARE;
