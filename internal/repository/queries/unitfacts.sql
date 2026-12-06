-- name: InsertUnitAttemptFact :batchexec
-- One fact per decided unit attempt of a finished run (B129), written with the run's fact in its
-- transaction; a fact that exists already (a second replica, a catch-up) is kept as it is.
INSERT INTO unit_attempt_facts (
    run_id, finished_on, finished_at, project_id, project, recipe, unit, directory, attempt, source, outcome,
    duration_milliseconds, retry, notice, full_key, assignment_id, agent_id, agent_session, queue_milliseconds,
    deliver_milliseconds, fetch_milliseconds, claim_milliseconds, fixtures_milliseconds, apply_milliseconds,
    handoff_milliseconds, command_milliseconds, collect_milliseconds, report_milliseconds, tests_omitted
) VALUES (
    @run_id, @finished_on, @finished_at, @project_id, @project, @recipe, @unit, @directory, @attempt, @source, @outcome,
    @duration_milliseconds, @retry, sqlc.narg(notice), sqlc.narg(full_key), sqlc.narg(assignment_id), sqlc.narg(agent_id),
    sqlc.narg(agent_session), sqlc.narg(queue_milliseconds), sqlc.narg(deliver_milliseconds), sqlc.narg(fetch_milliseconds),
    sqlc.narg(claim_milliseconds), sqlc.narg(fixtures_milliseconds), sqlc.narg(apply_milliseconds),
    sqlc.narg(handoff_milliseconds), sqlc.narg(command_milliseconds), sqlc.narg(collect_milliseconds),
    sqlc.narg(report_milliseconds), @tests_omitted
)
ON CONFLICT (finished_on, run_id, unit, attempt) DO NOTHING;

-- name: InsertTestFacts :exec
-- The executed tests of a batch of finished runs (B129), one statement for all of them (B5); a fact
-- that exists already is kept as it is.
INSERT INTO test_facts (run_id, finished_on, project_id, unit, attempt, test, outcome, duration_milliseconds)
-- One unnest per column, zipped in parallel: every array holds one element per test.
SELECT unnest(@run_ids::uuid[]), unnest(@finished_ons::date[]), unnest(@project_ids::uuid[]), unnest(@units::text[]),
    unnest(@attempts::bigint[]), unnest(@tests::text[]), unnest(@outcomes::text[]), unnest(@duration_milliseconds::bigint[])
ON CONFLICT (finished_on, run_id, unit, attempt, test) DO NOTHING;
