-- name: ListWantedFiles :many
-- The files between agents the record names, in pages by the key, for a new leader to compare with
-- its disk (B166). A build's binaries of a run that ended go anyway and are left out.
SELECT run_blobs.run_id, run_blobs.name, runs.project_id, run_blobs.sha256, run_blobs.bytes
FROM run_blobs JOIN runs ON runs.id = run_blobs.run_id
WHERE (run_blobs.run_id, run_blobs.name) > (@after_run::uuid, @after_name::text)
    AND NOT (run_blobs.transient AND runs.state IN ('finished', 'cancelled'))
ORDER BY run_blobs.run_id, run_blobs.name
LIMIT 1000;
