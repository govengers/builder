-- name: InsertUnitInputSet :one
-- The input set of an execution that stores its result (B122). The same execution's set again (a
-- write retried after a commit without an answer, B81, or two at once) waits for the other
-- writer, answers the stored set and says it inserted nothing: that execution's row is written.
INSERT INTO unit_input_sets (project_id, static_key, paths, environment, run_id, unit, attempt)
VALUES (@project_id, @static_key, @paths, @environment, @run_id, @unit, @attempt)
ON CONFLICT (project_id, run_id, unit, attempt) DO UPDATE SET run_id = excluded.run_id
RETURNING id, (xmax = 0)::boolean AS inserted;

-- name: UpsertUnitResult :exec
-- The newest write of a project's full key and trust stands (B122): a red after a green is never
-- hidden. judged_at is the database's clock at the write.
INSERT INTO unit_results (project_id, full_key, trust, outcome, run_id, unit, attempt, assignment_id, duration_milliseconds, tests, tests_omitted, input_set_id, judged_at)
VALUES (@project_id, @full_key, @trust, @outcome, @run_id, @unit, @attempt, @assignment_id, @duration_milliseconds, @tests, @tests_omitted, @input_set_id, clock_timestamp())
ON CONFLICT (project_id, full_key, trust) DO UPDATE SET
    outcome = excluded.outcome, run_id = excluded.run_id, unit = excluded.unit, attempt = excluded.attempt,
    assignment_id = excluded.assignment_id, duration_milliseconds = excluded.duration_milliseconds,
    tests = excluded.tests, tests_omitted = excluded.tests_omitted, input_set_id = excluded.input_set_id, judged_at = excluded.judged_at;

-- name: NewestUnitInputSet :one
-- The newest input set of a project's static key, which gives its units' full key (B121).
SELECT *
FROM unit_input_sets
WHERE project_id = @project_id AND static_key = @static_key
ORDER BY stored_at DESC, id DESC
LIMIT 1;

-- name: UnitInputSetOf :one
-- The input set an execution stored (B126: an attached unit's key is computed again from it).
SELECT *
FROM unit_input_sets
WHERE project_id = @project_id AND run_id = @run_id AND unit = @unit AND attempt = @attempt;

-- name: ReplayUnitResult :one
-- The row a unit replays (B122): its project's full key judged at most maximum_age_seconds ago by
-- the database's clock; a clean run reads only the clean row, a snapshot run the newer of both, on
-- a tie the red, then the clean one, so a tie never hides a red.
SELECT *
FROM unit_results
WHERE project_id = @project_id AND full_key = @full_key
  AND trust = ANY (@trusts::text[])
  AND judged_at >= clock_timestamp() - make_interval(secs => @maximum_age_seconds::double precision)
ORDER BY judged_at DESC, outcome DESC, trust
LIMIT 1;
