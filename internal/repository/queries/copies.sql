-- name: ListWantedFiles :many
-- The files between agents the record names, in pages by the key, for a new leader to compare with
-- its disk (B166). A build's binaries of a run that ended go anyway and are left out.
SELECT run_blobs.run_id, run_blobs.name, runs.project_id, run_blobs.sha256, run_blobs.bytes
FROM run_blobs JOIN runs ON runs.id = run_blobs.run_id
WHERE (run_blobs.run_id, run_blobs.name) > (@after_run::uuid, @after_name::text)
    AND NOT (run_blobs.transient AND runs.state IN ('finished', 'cancelled'))
ORDER BY run_blobs.run_id, run_blobs.name
LIMIT 1000;

-- name: ListLogEnds :many
-- How the logs of these runs, builds and units stand (B166). A run's own log is over with its run,
-- a units run's only once the server owes it nothing more. A build's or unit's execution has the
-- generation of its fence; a command's assignment is its run's row.
SELECT runs.id, 1::bigint AS generation,
    (runs.state IN ('finished', 'cancelled')
        AND NOT EXISTS (SELECT 1 FROM run_unit_logs WHERE run_unit_logs.run_id = runs.id AND NOT run_unit_logs.settled))::boolean AS over,
    runs.log_bytes
FROM runs WHERE runs.id = ANY(@ids::uuid[])
UNION ALL
SELECT id, fence, (state <> 'assigned')::boolean, log_bytes
FROM assignments WHERE id = ANY(@ids::uuid[]) AND kind <> 'command';

-- name: ListLogsOverSince :many
-- The logs that ended within that long, as ListLogEnds has them, those not over yet too (a units
-- run the server still owes something): what a leader names to its standbys while it leads. Both halves are read through the indexes of the ends. One query without
-- pages, since each page would read the whole window anew: the time bounds it.
-- @sqlc-vet-disable no-unbounded-list
SELECT runs.id, 1::bigint AS generation,
    (runs.state IN ('finished', 'cancelled')
        AND NOT EXISTS (SELECT 1 FROM run_unit_logs WHERE run_unit_logs.run_id = runs.id AND NOT run_unit_logs.settled))::boolean AS over,
    runs.log_bytes
FROM runs
WHERE coalesce(runs.finished_at, runs.cancelled_at) >= now() - make_interval(secs => @within_seconds::float8)
UNION ALL
SELECT assignments.id, assignments.fence, true, assignments.log_bytes
FROM assignments
WHERE assignments.state <> 'assigned' AND assignments.kind <> 'command'
    AND assignments.ended_at >= now() - make_interval(secs => @within_seconds::float8);
