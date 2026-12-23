-- name: WriteAssignment :execrows
-- Writes an assignment as a move decided it (B83), guarded like a run's move: a new one only
-- while none of its id exists (expected_fence 0), a written one only while it still has the
-- fence and state the move saw. A new fence's write is a new assignment of the same id, assigned
-- now; ended_at is the database's clock when it leaves `assigned`.
INSERT INTO assignments (
    id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at,
    verdict, exit_code, summary, image_digest, log_bytes, delivered_at, reported_at, agent_stages, sandbox_kind, timed_out, load, payload
)
SELECT @id, @run_id, @kind, sqlc.narg(unit), sqlc.narg(attempt), @agent_id, @agent_session, @fence, @state, clock_timestamp(),
       CASE WHEN @state::text = 'assigned' THEN NULL ELSE clock_timestamp() END,
       sqlc.narg(verdict), sqlc.narg(exit_code), @summary, sqlc.narg(image_digest), sqlc.narg(log_bytes),
       sqlc.narg(delivered_at), sqlc.narg(reported_at), sqlc.narg(agent_stages), sqlc.narg(sandbox_kind), @timed_out, sqlc.narg(load), sqlc.narg(payload)
-- a row to conflict with: a new one, or one that exists (never a written one made anew)
WHERE @expected_fence::bigint = 0 OR EXISTS (SELECT 1 FROM assignments WHERE assignments.id = @id)
ON CONFLICT (id) DO UPDATE SET
    agent_id = excluded.agent_id, agent_session = excluded.agent_session, fence = excluded.fence, state = excluded.state,
    assigned_at = CASE WHEN excluded.fence <> assignments.fence THEN excluded.assigned_at ELSE assignments.assigned_at END,
    ended_at = CASE WHEN excluded.state = 'assigned' THEN NULL ELSE coalesce(assignments.ended_at, excluded.ended_at) END,
    verdict = excluded.verdict, exit_code = excluded.exit_code, summary = excluded.summary, image_digest = excluded.image_digest,
    log_bytes = excluded.log_bytes, delivered_at = excluded.delivered_at, reported_at = excluded.reported_at,
    agent_stages = excluded.agent_stages, sandbox_kind = excluded.sandbox_kind, timed_out = excluded.timed_out, load = excluded.load, payload = excluded.payload,
    -- a new fence's sandbox is its own released's
    sandbox_id = CASE WHEN excluded.fence <> assignments.fence THEN NULL ELSE assignments.sandbox_id END
WHERE assignments.fence = @expected_fence AND assignments.state = @expected_state;

-- name: ListHeadAssignmentsOfRuns :many
-- The first assignment of each of these runs: an M3 run's command, whose id is its run's (B130),
-- or a units run's build (B120); one each, by the uniqueness of a run's kind (00046).
SELECT * FROM assignments WHERE run_id = ANY(@runs::uuid[]) AND kind IN ('command', 'build');

-- name: AdoptRunningAssignments :execrows
-- The assignments of the running runs a server before 00041 took after the migration (a rollback
-- and its roll forward): from the runs' own columns, as 00042 fills them, each once.
INSERT INTO assignments (id, run_id, kind, agent_id, agent_session, fence, state, assigned_at)
SELECT id, id, 'command', agent_id, agent_session, greatest(assignment_fence, 1), 'assigned', coalesce(started_at, slot_granted_at, created_at)
FROM runs
WHERE state = 'running' AND agent_id IS NOT NULL AND agent_session IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM assignments WHERE assignments.id = runs.id)
ON CONFLICT (id) DO NOTHING;

-- name: RecordAssignmentSandbox :execrows
-- The sandbox of an assignment, as its agent's released names it (B90): once, by the agent and
-- fence that hold or held it; a released of another assignment or a second one changes nothing.
UPDATE assignments SET sandbox_id = @sandbox_id
WHERE id = @id AND agent_id = @agent_id AND fence = @fence AND sandbox_id IS NULL;

-- name: GetAssignment :one
SELECT * FROM assignments WHERE id = @id;

-- name: LockHeldAssignmentsOfRun :many
-- The build's and units' assignments of a run that agents hold, locked until the transaction ends:
-- a cancel's (B123), in id order. Through assignments_run; held ones are bounded by the run's units
-- and its build (B120), one row beyond that bound so that a full page shows.
SELECT id FROM assignments WHERE run_id = @run_id AND state = 'assigned' AND kind <> 'command' ORDER BY id LIMIT 2502 FOR UPDATE;

-- name: ListHeldUnitAssignments :many
-- The builds' and units' assignments agents hold (B83, B85): what a leading period learns from the
-- record at its start, beside the M3 runs. Through assignments_agent_assigned's predicate; bounded
-- by the agents' slots, one row beyond the bound so that a full page shows.
SELECT * FROM assignments WHERE state = 'assigned' AND kind <> 'command' ORDER BY assigned_at, id LIMIT 10001;

-- name: ListHeldUnitAssignmentsOfAgent :many
-- The builds' and units' assignments an agent holds (B83, B86): what its hello is reconciled with
-- beside its running M3 runs. Through assignments_agent_assigned.
SELECT * FROM assignments
WHERE agent_id = @agent_id AND state = 'assigned' AND kind <> 'command'
ORDER BY assigned_at, id
LIMIT 1001;

-- name: GetBuildAssignment :one
-- The run's build, the latest if it was given out again.
SELECT * FROM assignments WHERE run_id = @run_id AND kind = 'build' ORDER BY assigned_at DESC, id DESC LIMIT 1;

-- name: ListUnitAssignmentsEndedSince :many
-- The builds' and units' assignments that ended since a time (B89): their logs' copies may still
-- take the last fence's bytes. A page at a time after the assignment (after_ended_at, after_id)
-- the previous page ended with.
SELECT * FROM assignments
WHERE state <> 'assigned' AND kind <> 'command' AND ended_at >= @since::timestamptz
    AND (ended_at, id) > (@after_ended_at::timestamptz, @after_id::uuid)
ORDER BY ended_at, id
LIMIT @maximum;
