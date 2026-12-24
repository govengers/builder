-- name: ShareRunningAssignment :one
-- The assignment an upload writes for, while it still runs as that agent's with that fence (B144):
-- shared until the transaction ends, so it cannot settle under the row being written. After the
-- run's lock (LockRunForBlobs), the one lock order (B143). None where the agent's key does not
-- allow the run's project (B175): the write holds the key's row already, so a binding that
-- committed while the bytes came is seen, and one that comes later waits for this write.
SELECT assignments.id FROM assignments
JOIN api_keys ON api_keys.id = assignments.agent_id
JOIN runs ON runs.id = assignments.run_id
JOIN projects ON projects.id = runs.project_id
WHERE assignments.id = @id AND assignments.run_id = @run_id AND assignments.agent_id = @agent_id AND assignments.fence = @fence
  AND assignments.state = 'assigned' AND (api_keys.projects IS NULL OR projects.name = ANY(api_keys.projects))
FOR SHARE OF assignments;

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
-- One of the same name as a file the run was only given (a follower's input, B168) replaces it.
INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
SELECT @run_id, name, sha256, bytes, executable, transient FROM run_blobs
WHERE run_blobs.run_id = @source_run_id AND NOT transient
ON CONFLICT (run_id, name) DO UPDATE
SET sha256 = excluded.sha256, bytes = excluded.bytes, executable = excluded.executable, transient = excluded.transient
WHERE run_blobs.transient;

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

-- name: GetNamedBlobBytes :one
-- What the files between agents take on the data volume by the record: a hash once per project
-- (B144), the binaries of ended unit runs left out, which go whatever the total. The open bytes are
-- those of them a run that has not ended holds, or a part whose split run has not: no removal over
-- the total takes them.
SELECT coalesce(sum(held.bytes), 0)::bigint AS bytes,
    coalesce(sum(held.bytes) FILTER (WHERE held.open), 0)::bigint AS open_bytes
FROM (
    SELECT max(run_blobs.bytes) AS bytes,
        bool_or(own.run_id IS NULL OR (runs.parent_run IS NOT NULL AND split.run_id IS NULL)) AS open
    FROM run_blobs
    JOIN runs ON runs.id = run_blobs.run_id
    LEFT JOIN run_files AS own ON own.run_id = runs.id
    LEFT JOIN run_files AS split ON split.run_id = runs.parent_run
    WHERE NOT (run_blobs.transient AND runs.state IN ('finished', 'cancelled'))
    GROUP BY runs.project_id, run_blobs.sha256
) AS held;

-- name: ListRunsOverBlobTotal :many
-- The runs whose files go so that the record names @maximum_bytes or fewer (B144), in one
-- statement, so the total and what goes are of one snapshot: ended runs, a part only once its split
-- run ended (the closing part is still to be given its files, B140), oldest end first. A hash is
-- freed with the last run that names it, never while a run that stays does, and a run that would
-- free nothing keeps its files, one whose files are empty too. All that free something when they cannot free that much.
WITH removable AS (
    SELECT own.run_id AS id, coalesce(split.ended_at, own.ended_at) AS ended_at
    FROM run_files AS own
    JOIN runs ON runs.id = own.run_id
    LEFT JOIN run_files AS split ON split.run_id = runs.parent_run
    WHERE (runs.parent_run IS NULL OR split.run_id IS NOT NULL)
      AND EXISTS (SELECT FROM run_blobs WHERE run_blobs.run_id = own.run_id)
), ranked AS (
    SELECT removable.id, row_number() OVER (ORDER BY removable.ended_at, removable.id) AS rank FROM removable
), hashes AS (
    SELECT runs.project_id, run_blobs.sha256, max(run_blobs.bytes) AS bytes, max(ranked.rank) AS freed_at,
        count(*) = count(ranked.id) AS freeable
    FROM run_blobs
    JOIN runs ON runs.id = run_blobs.run_id
    LEFT JOIN ranked ON ranked.id = run_blobs.run_id
    WHERE NOT (run_blobs.transient AND runs.state IN ('finished', 'cancelled'))
    GROUP BY runs.project_id, run_blobs.sha256
), excess AS (
    SELECT coalesce(sum(hashes.bytes), 0) - @maximum_bytes::bigint AS bytes FROM hashes
), freed AS (
    SELECT hashes.freed_at, sum(hashes.bytes) OVER (ORDER BY hashes.freed_at) AS bytes FROM hashes
    WHERE hashes.freeable AND hashes.bytes > 0
), cutoff AS (
    SELECT coalesce(
        (SELECT min(freed.freed_at) FROM freed, excess WHERE freed.bytes >= excess.bytes),
        (SELECT max(freed.freed_at) FROM freed)) AS rank
), freeing AS (
    SELECT DISTINCT run_blobs.run_id AS id
    FROM run_blobs
    JOIN runs ON runs.id = run_blobs.run_id
    JOIN hashes ON hashes.project_id = runs.project_id AND hashes.sha256 = run_blobs.sha256
    CROSS JOIN cutoff
    WHERE hashes.freeable AND hashes.bytes > 0 AND hashes.freed_at <= cutoff.rank
)
SELECT ranked.id FROM ranked
JOIN freeing ON freeing.id = ranked.id
CROSS JOIN excess
WHERE excess.bytes > 0
ORDER BY ranked.rank
LIMIT @maximum;

-- name: ListPartsWithExpiredFiles :many
-- The ended parts that still have files and whose split run ended longer ago than they keep them
-- (B140): @preparing_seconds for a part others need, which its run's record says, @kept_seconds for
-- every other. A part's files are read within its split run alone, which has ended.
SELECT own.run_id FROM run_files AS own
JOIN runs ON runs.id = own.run_id
JOIN run_files AS split ON split.run_id = runs.parent_run
WHERE split.ended_at < now() - make_interval(secs => CASE WHEN runs.part_files->>'prepares' = 'true'
        THEN @preparing_seconds::float8 ELSE @kept_seconds::float8 END)
  AND EXISTS (SELECT FROM run_blobs WHERE run_blobs.run_id = own.run_id)
ORDER BY split.ended_at, own.run_id
LIMIT @maximum;

-- name: LockRunsOfBlobs :many
-- Against an answer that names one as its source, which holds the row FOR SHARE (B74): skipped.
-- A source an answer copied since the ranking is marked all the same, though its files free nothing
-- now: one execution more, no wrong result.
SELECT run_id FROM run_files WHERE run_id = ANY(@ids::uuid[]) FOR UPDATE SKIP LOCKED;

-- name: CountRunBlobs :many
-- The number of files of each of these runs, what a removal's batches are bounded by.
SELECT run_id, count(*) AS files FROM run_blobs WHERE run_id = ANY(@ids::uuid[]) GROUP BY run_id;

-- name: RemoveRunBlobs :one
-- Takes the files of the locked runs, and marks the runs that had files an answer passes on, so
-- none names them as its source from here on (B144). Answers what it took: the rows, the bytes no
-- run of the project names any more, the runs that lost rows and those it marked.
WITH gone AS (
    DELETE FROM run_blobs WHERE run_blobs.run_id = ANY(@ids::uuid[])
    RETURNING run_blobs.run_id, run_blobs.sha256, run_blobs.bytes, run_blobs.transient
), marked AS (
    UPDATE run_files SET blobs_removed_at = now() WHERE run_files.run_id IN (SELECT gone.run_id FROM gone WHERE NOT gone.transient)
    RETURNING run_files.run_id
), deleted AS (
    SELECT runs.project_id, gone.sha256, max(gone.bytes) AS bytes
    FROM gone
    JOIN runs ON runs.id = gone.run_id
    GROUP BY runs.project_id, gone.sha256
), unnamed AS (
    -- each hash is looked for once, however many of the rows name it
    SELECT deleted.bytes FROM deleted
    WHERE NOT EXISTS (
        SELECT FROM run_blobs AS kept JOIN runs AS keeper ON keeper.id = kept.run_id
        WHERE kept.sha256 = deleted.sha256 AND keeper.project_id = deleted.project_id AND NOT kept.run_id = ANY(@ids::uuid[]))
)
SELECT
    (SELECT count(*) FROM gone) AS files,
    (SELECT coalesce(sum(unnamed.bytes), 0) FROM unnamed)::bigint AS freed,
    ARRAY(SELECT DISTINCT gone.run_id FROM gone)::uuid[] AS runs,
    ARRAY(SELECT marked.run_id FROM marked)::uuid[] AS marked,
    now()::timestamptz AS removed_at;
