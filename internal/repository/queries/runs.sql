-- name: InsertRun :one
-- created_at is when the request arrived, before a run with ref's tree was counted (design B92),
-- at most the database's clock, so a skewed server clock never puts it after queued_at; every
-- transition time is the clock's at its statement (clock_timestamp), not its transaction's
-- start, so the times keep their order: requested, queued, finished.
INSERT INTO runs (id, project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, tree_hash, push_token_hash, requested_by,
                  fresh, created_at, queued_at, tree_files, tree_bytes, tree_submodules)
VALUES (@id, @project_id, @recipe, @command, @timeout_seconds, @kind, @image, @state, @commit_hash, @tree_hash, @push_token_hash, @requested_by,
        @fresh, LEAST(@requested_at::timestamptz, clock_timestamp()), CASE WHEN @state::text = 'queued' THEN clock_timestamp() END,
        sqlc.narg(tree_files), sqlc.narg(tree_bytes), sqlc.narg(tree_submodules))
RETURNING id;

-- name: ListRunsByIDs :many
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.id = ANY(@ids::uuid[]);

-- name: GetRun :one
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.id = @id;

-- name: MoveRun :execrows
-- One guarded statement per transition (design B62): it writes only while the run is still in
-- the state its move was decided on, so of a cancel and a start that race exactly one wins and a
-- terminal state never changes. The time of the state it enters is the database's clock at the
-- statement, so two moves in one transaction keep their order (a refusal at intake, B92).
UPDATE runs SET
    state = @state, verdict = @verdict, commit_hash = @commit_hash, tree_hash = @tree_hash,
    exit_code = @exit_code, summary = @summary, cancelled_by = @cancelled_by, image_digest = @image_digest,
    tree_files = sqlc.narg(tree_files), tree_bytes = sqlc.narg(tree_bytes), tree_submodules = sqlc.narg(tree_submodules),
    answered_from = @answered_from, saved_seconds = @saved_seconds,
    workspace_commit = @workspace_commit, execution_policy = @execution_policy,
    queued_at = CASE WHEN @state::text = 'queued' THEN clock_timestamp() ELSE queued_at END,
    started_at = CASE WHEN @state::text = 'running' THEN clock_timestamp() ELSE started_at END,
    -- clock_timestamp(), not the transaction's start: an executed finish takes the key's lock
    -- first (LockAnswerKey), and its time must order it after the finishes that held the lock
    -- before it (design B74).
    finished_at = CASE WHEN @state::text = 'finished' THEN clock_timestamp() ELSE finished_at END,
    -- an executed run the recipe judged takes its place in the key's order while it holds the
    -- key's lock (design B74)
    judged_order = CASE WHEN @judged::boolean THEN nextval('runs_judged_order') ELSE judged_order END,
    cancelled_at = CASE WHEN @state::text = 'cancelled' THEN clock_timestamp() ELSE cancelled_at END
WHERE id = @id AND state = @expected_state;

-- name: GetRunPushTokenHash :one
SELECT push_token_hash FROM runs WHERE id = @id;

-- name: ListRunsInStates :many
-- The open runs the dispatcher reconciles at startup and reads again on a resync (design B66),
-- oldest first, one page after the run (after_created_at, after_id).
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.state = ANY(@states::text[]) AND (runs.created_at, runs.id) > (@after_created_at::timestamptz, @after_id::uuid)
ORDER BY runs.created_at, runs.id
LIMIT @maximum;

-- name: GetTreeTotals :one
-- The totals of a tree of the project, from any run that counted it (design B92): equal trees
-- have equal totals, so the run of a base that is pruned or forgotten is not needed.
SELECT tree_files::bigint AS files, tree_bytes::bigint AS bytes, tree_submodules::bigint AS submodules
FROM runs
WHERE project_id = @project_id AND tree_hash = @tree_hash AND tree_files IS NOT NULL
LIMIT 1;

-- name: NewestJudgedRun :one
-- The newest executed run of the key of design B74 that the recipe judged (green or red; errored
-- is the infrastructure's): newest by judged_order, never by a clock, which can step back. Whether
-- it finished at most maximum_age_seconds ago by the database's clock comes beside it. The one read
-- that answers a run from the record, on the index runs_answer; only a green one within the age
-- answers.
SELECT sqlc.embed(runs), projects.name AS project,
    (runs.finished_at >= now() - make_interval(secs => @maximum_age_seconds::double precision))::boolean AS within_age
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.project_id = @project_id AND runs.tree_hash = @tree_hash AND runs.image_digest = @image_digest
  AND runs.workspace_commit = @workspace_commit AND runs.execution_policy = @execution_policy
  AND runs.state = 'finished' AND runs.verdict IN ('green', 'red') AND runs.answered_from IS NULL
  AND runs.command = @command::text[] AND runs.kind = @kind AND runs.timeout_seconds = @timeout_seconds
  AND runs.judged_order IS NOT NULL
ORDER BY runs.judged_order DESC
LIMIT 1;

-- name: AnswerRun :execrows
-- The answer from the record (design B74), one guarded statement (B62) after LockAnswerKey and
-- LockQueuedRun: the run is still queued, and its source is still the newest judged run of the key
-- by judged_order, green, and within the age by the database's clock now (clock_timestamp(), not
-- the transaction's start: the locks may have been waited for). A red that finished since, or a source grown too old, writes
-- nothing, and the run executes.
UPDATE runs SET
    state = 'finished', verdict = 'green', exit_code = 0, summary = @summary,
    tree_hash = @tree_hash, image_digest = @image_digest, workspace_commit = @workspace_commit,
    execution_policy = @execution_policy, answered_from = @answered_from, saved_seconds = @saved_seconds,
    finished_at = clock_timestamp()
WHERE runs.id = @id AND runs.state = 'queued'
  AND @answered_from::uuid = (
    SELECT judged.id FROM runs AS judged
    WHERE judged.project_id = @project_id AND judged.tree_hash = @tree_hash AND judged.image_digest = @image_digest
      AND judged.workspace_commit = @workspace_commit AND judged.execution_policy = @execution_policy
      AND judged.state = 'finished' AND judged.verdict IN ('green', 'red') AND judged.answered_from IS NULL
      AND judged.command = @command::text[] AND judged.kind = @kind AND judged.timeout_seconds = @timeout_seconds
      AND judged.judged_order IS NOT NULL
    ORDER BY judged.judged_order DESC
    LIMIT 1)
  AND EXISTS (
    SELECT 1 FROM runs AS green WHERE green.id = @answered_from AND green.verdict = 'green'
      AND green.finished_at >= clock_timestamp() - make_interval(secs => @maximum_age_seconds::double precision));


-- name: LockAnswerKey :exec
-- Orders, within one transaction, an answer from the record and the finish of an executed run of
-- the same key (design B74): the answer's re-check then sees a red that finished before it.
SELECT pg_advisory_xact_lock(@key::bigint);

-- name: LockQueuedRun :one
-- Takes the row lock of a run an answer is about to move (design B74), before its guarded
-- statement checks the source's age: a move that holds the row (a cancel) is waited for first.
SELECT state FROM runs WHERE id = @id FOR UPDATE;

-- name: KeepSourceFiles :one
-- Holds the files of an answer's source against housekeeping (design B74, B75) for the answer's
-- transaction: the source's row of run_files FOR SHARE, which the mark's FOR UPDATE SKIP LOCKED
-- passes by; it answers whether the files are still kept. An answer waits for a mark that holds the
-- row, and then finds it marked.
SELECT (pruned_at IS NULL)::boolean AS kept FROM run_files WHERE run_id = @id FOR SHARE;

-- name: RecordSourceEnd :exec
-- Records the end of an answer's source in run_files when the backfill has not yet (B75), so the
-- answer can hold its row.
INSERT INTO run_files (run_id, ended_at)
SELECT id, coalesce(finished_at, cancelled_at) FROM runs WHERE id = @id AND state IN ('finished', 'cancelled')
ON CONFLICT (run_id) DO NOTHING;
