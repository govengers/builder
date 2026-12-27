-- name: CommitWithoutWaiting :exec
-- The transaction's commit does not wait for the disk: the header's synchronous commit after it
-- covers the chunk, since the log is written in order (B167).
SELECT set_config('synchronous_commit', 'off', true);

-- name: InsertPushedPackChunk :exec
INSERT INTO pushed_pack_chunks (receive_id, number, body)
VALUES (@receive_id, @number, @body);

-- name: InsertPushedPack :execrows
-- The header, only over the chunks it names, all there with their bytes. A run keeps its first:
-- a push kept for a count wrote it before the queue does.
INSERT INTO pushed_packs (run_id, project_id, receive_id, tip, tree, parent, chunks, bytes, sha256)
SELECT @run_id, @project_id, @receive_id, @tip, @tree, @parent, @chunks::bigint, @bytes::bigint, @sha256
FROM pushed_pack_chunks
WHERE receive_id = @receive_id
HAVING count(*) = @chunks::bigint AND sum(octet_length(body)) = @bytes::bigint
ON CONFLICT (run_id) DO NOTHING;

-- name: DeletePushedPack :exec
DELETE FROM pushed_packs
WHERE run_id = @run_id;

-- name: PushedPack :one
SELECT *
FROM pushed_packs
WHERE run_id = @run_id;

-- name: ListPushedPacks :many
-- The kept pushes, oldest first, a page at a time: a new leader replays them in this order, since
-- a push leans only on bases of pushes committed before it (B167).
SELECT run_id, project_id, tip, tree, created_at
FROM pushed_packs
WHERE (created_at, run_id) > (@after_created_at::timestamptz, @after_run::uuid)
ORDER BY created_at, run_id
LIMIT @maximum;

-- name: PushedPackChunk :one
SELECT body
FROM pushed_pack_chunks
WHERE receive_id = @receive_id AND number = @number;

-- name: SweepPushedPacks :execrows
-- The headers older than the cut whose run no longer waits or is queued.
DELETE FROM pushed_packs
WHERE pushed_packs.created_at < @cut
    AND NOT EXISTS (SELECT 1 FROM runs WHERE runs.id = pushed_packs.run_id AND runs.state IN ('waiting', 'queued'));

-- name: SweepPushedPackChunks :execrows
-- The chunks older than the cut that no header names.
DELETE FROM pushed_pack_chunks
WHERE pushed_pack_chunks.created_at < @cut
    AND NOT EXISTS (SELECT 1 FROM pushed_packs WHERE pushed_packs.receive_id = pushed_pack_chunks.receive_id);
