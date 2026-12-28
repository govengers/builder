-- name: InsertRun :one
-- A run as requested (design B10). A request that names a request id the key already used for the
-- project is that request again (B131): it creates nothing, and answers the run the first one
-- created, provided it asks the same (recipe, fresh, first, last, a push or the same ref; else no row, a
-- conflict). A repeat of a run that still waits for its push takes the new push token's hash: the
-- first answer, and its token, may never have reached the client. The run's id and its token's
-- hash say which happened.
INSERT INTO runs (id, project_id, recipe, command, units, timeout_seconds, kind, image, state, commit_hash, push_token_hash, requested_by, fresh, request_id, parts, queued_at, line, first_in_project, last_of_all)
VALUES (@id, @project_id, @recipe, @command, @units, @timeout_seconds, @kind, @image, @state, @commit_hash, @push_token_hash, @requested_by, @fresh, sqlc.narg(request_id), @parts,
        CASE WHEN @state::text = 'queued' THEN now() END, sqlc.narg(line), @first_in_project, @last_of_all)
ON CONFLICT (requested_by, project_id, request_id) WHERE request_id IS NOT NULL DO UPDATE SET
    push_token_hash = CASE WHEN runs.state = 'waiting' AND runs.push_token_hash IS NOT NULL THEN EXCLUDED.push_token_hash ELSE runs.push_token_hash END
WHERE runs.recipe = EXCLUDED.recipe AND runs.fresh = EXCLUDED.fresh AND runs.first_in_project = EXCLUDED.first_in_project AND runs.last_of_all = EXCLUDED.last_of_all
  AND (runs.push_token_hash IS NULL) = (EXCLUDED.push_token_hash IS NULL)
  AND (EXCLUDED.push_token_hash IS NOT NULL OR runs.commit_hash = EXCLUDED.commit_hash)
RETURNING id, push_token_hash;

-- name: GetRunIDByRequest :one
-- The run a request with this request id created (B131), held against a change until the
-- transaction ends.
SELECT id FROM runs
WHERE requested_by = @requested_by AND project_id = @project_id AND request_id = @request_id
FOR UPDATE;

-- name: RepeatRun :one
-- A request repeated under its request id, against the run the first one created (B131): it
-- answers that run when the repeat asks the same as InsertRun's conflict compares it (recipe,
-- fresh, first, last, a push or the same ref; else no row, a conflict), and gives a run that still waits for
-- its push the new push token's hash.
UPDATE runs SET
    push_token_hash = CASE WHEN state = 'waiting' AND push_token_hash IS NOT NULL THEN sqlc.narg(push_token_hash) ELSE push_token_hash END
WHERE id = @id AND recipe = @recipe AND fresh = @fresh AND first_in_project = @first_in_project AND last_of_all = @last_of_all
  AND (push_token_hash IS NULL) = (sqlc.narg(push_token_hash)::bytea IS NULL)
  AND (sqlc.narg(push_token_hash)::bytea IS NOT NULL OR commit_hash = sqlc.narg(commit_hash))
RETURNING push_token_hash;

-- name: ListRunsByIDs :many
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.id = ANY(@ids::uuid[]);

-- name: GetRun :one
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at, split.queued_at AS split_queued_at, red.finished_at AS split_red_at, now()::timestamptz AS read_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN runs AS split ON split.id = runs.parent_run
    LEFT JOIN runs AS red ON split.state NOT IN ('finished', 'cancelled') AND red.id = (SELECT id FROM runs AS part WHERE part.parent_run = runs.parent_run AND part.verdict = 'red' ORDER BY part.finished_at LIMIT 1)
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.id = @id;

-- name: GetRunAt :one
-- A run as GetRun reads it, with the database's clock at the read: the time since its queue on
-- one clock (design B99).
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at, split.queued_at AS split_queued_at, red.finished_at AS split_red_at, clock_timestamp()::timestamptz AS read_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN runs AS split ON split.id = runs.parent_run
    LEFT JOIN runs AS red ON split.state NOT IN ('finished', 'cancelled') AND red.id = (SELECT id FROM runs AS part WHERE part.parent_run = runs.parent_run AND part.verdict = 'red' ORDER BY part.finished_at LIMIT 1)
WHERE runs.id = @id;

-- name: MoveRun :execrows
-- One guarded statement per transition (design B62): it writes only while the run is still in
-- the state its move was decided on, so of a cancel and a start that race exactly one wins and a
-- terminal state never changes. The time of the state it enters is the database's clock at the
-- statement, so two moves in one transaction keep their order (a refusal at intake, B92); the
-- stages a run passed before it (B8) travel with the transition, never in a statement of their
-- own (B5). A waiting deadline's end is guarded besides, when guard_maintenance says so, on the
-- deadline it expired for: a collection's window that moved it meanwhile wins (B66, B117).
UPDATE runs SET
    state = @state, verdict = @verdict, commit_hash = @commit_hash, tree_hash = @tree_hash,
    exit_code = @exit_code, timed_out = @timed_out, summary = @summary, cancelled_by = @cancelled_by, image_digest = @image_digest,
    tree_files = sqlc.narg(tree_files), tree_bytes = sqlc.narg(tree_bytes), tree_submodules = sqlc.narg(tree_submodules),
    push_began_at = @push_began_at, push_received_at = @push_received_at, pack_bytes = @pack_bytes, pack_objects = @pack_objects,
    slot_granted_at = @slot_granted_at, checkout_began_at = @checkout_began_at, checkout_ended_at = @checkout_ended_at,
    checkout_files = @checkout_files, checkout_bytes = @checkout_bytes, sandbox_prepared_at = @sandbox_prepared_at,
    image_ready_at = @image_ready_at, network_created_at = @network_created_at, container_created_at = @container_created_at,
    sandbox_created_at = @sandbox_created_at,
    command_started_at = @command_started_at, command_ended_at = @command_ended_at, sandbox_removed_at = @sandbox_removed_at,
    log_bytes = @log_bytes, delivered_at = @delivered_at, reported_at = @reported_at, agent_stages = @agent_stages, load = @load,
    server_version = @server_version,
    answered_from = @answered_from, saved_seconds = @saved_seconds,
    workspace_commit = @workspace_commit, execution_policy = @execution_policy,
    agent_id = @agent_id,
    -- a run moved off an agent (running to queued) keeps its place in the queue and has no start
    queued_at = CASE WHEN @state::text = 'queued' AND @expected_state::text <> 'running' THEN clock_timestamp() ELSE queued_at END,
    -- an agent's run assigned again keeps its start (B83)
    started_at = CASE
        WHEN @state::text = 'running' AND @expected_state::text <> 'running' THEN clock_timestamp()
        WHEN @state::text = 'queued' AND @expected_state::text = 'running' THEN NULL
        ELSE started_at
    END,
    -- clock_timestamp(), not the transaction's start: an executed finish takes the key's lock
    -- first (LockAnswerKey), and its time must order it after the finishes that held the lock
    -- before it (design B74).
    finished_at = CASE WHEN @state::text = 'finished' THEN clock_timestamp() ELSE finished_at END,
    -- an executed run the recipe judged takes its place in the key's order while it holds the
    -- key's lock (design B74)
    judged_order = CASE WHEN @judged::boolean THEN nextval('runs_judged_order') ELSE judged_order END,
    cancelled_at = CASE WHEN @state::text = 'cancelled' THEN clock_timestamp() ELSE cancelled_at END
-- (an agent's run's assignment is written and guarded beside it: WriteAssignment, B83)
WHERE id = @id AND state = @expected_state
    AND (NOT @guard_maintenance::boolean OR maintenance_until IS NOT DISTINCT FROM sqlc.narg(expected_maintenance_until)::timestamptz);

-- name: GetRunPushTokenHash :one
SELECT push_token_hash FROM runs WHERE id = @id;

-- name: ListRunsInStates :many
-- The open runs the dispatcher reconciles at startup and reads again on a resync (design B66),
-- oldest first, one page after the run (after_created_at, after_id).
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at, split.queued_at AS split_queued_at, red.finished_at AS split_red_at, now()::timestamptz AS read_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN runs AS split ON split.id = runs.parent_run
    LEFT JOIN runs AS red ON split.state NOT IN ('finished', 'cancelled') AND red.id = (SELECT id FROM runs AS part WHERE part.parent_run = runs.parent_run AND part.verdict = 'red' ORDER BY part.finished_at LIMIT 1)
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.state = ANY(@states::text[]) AND (runs.created_at, runs.id) > (@after_created_at::timestamptz, @after_id::uuid)
ORDER BY runs.created_at, runs.id
LIMIT @maximum;

-- name: ListRunsForFigures :many
-- What the live figures are rebuilt from (internal/service/figures.go): the open runs, the runs
-- that ended since @ended_since, and those that got their slot since @slot_since; a page in id
-- order after the run @after_id, read in one snapshot (RunRepository.ForFigures).
SELECT sqlc.embed(runs), projects.name AS project
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.id > @after_id::uuid
  AND (runs.state IN ('waiting', 'queued', 'running')
       OR runs.finished_at >= @ended_since::timestamptz
       OR runs.cancelled_at >= @ended_since::timestamptz
       OR runs.slot_granted_at >= @slot_since::timestamptz)
ORDER BY runs.id
LIMIT @maximum;

-- name: RecordRunMaintenance :execrows
-- The end of the object collection's window that refused a push of a waiting run (B66, B117):
-- only while the run waits, and only a later end than the one recorded, so its waiting deadline
-- moves forward only and no state changes (B62).
UPDATE runs SET maintenance_until = @maintenance_until
WHERE id = @id AND state = 'waiting' AND (maintenance_until IS NULL OR maintenance_until < @maintenance_until);

-- name: RecordCancelledRunStages :execrows
-- The stages a cancelled run's execution passed before it stopped (B8): only the measurements,
-- and only while the run is cancelled, so no state ever changes (B62); a stage known already stays,
-- and a write that adds nothing touches no row. The casts type the parameters the WHERE reads alone.
UPDATE runs SET
    slot_granted_at = COALESCE(slot_granted_at, sqlc.narg(slot_granted_at)),
    checkout_began_at = COALESCE(checkout_began_at, sqlc.narg(checkout_began_at)),
    checkout_ended_at = COALESCE(checkout_ended_at, sqlc.narg(checkout_ended_at)),
    checkout_files = COALESCE(checkout_files, sqlc.narg(checkout_files)),
    checkout_bytes = COALESCE(checkout_bytes, sqlc.narg(checkout_bytes)),
    sandbox_prepared_at = COALESCE(sandbox_prepared_at, sqlc.narg(sandbox_prepared_at)),
    image_ready_at = COALESCE(image_ready_at, sqlc.narg(image_ready_at)),
    network_created_at = COALESCE(network_created_at, sqlc.narg(network_created_at)),
    container_created_at = COALESCE(container_created_at, sqlc.narg(container_created_at)),
    sandbox_created_at = COALESCE(sandbox_created_at, sqlc.narg(sandbox_created_at)),
    command_started_at = COALESCE(command_started_at, sqlc.narg(command_started_at)),
    command_ended_at = COALESCE(command_ended_at, sqlc.narg(command_ended_at)),
    sandbox_removed_at = COALESCE(sandbox_removed_at, sqlc.narg(sandbox_removed_at)),
    log_bytes = COALESCE(log_bytes, sqlc.narg(log_bytes))
WHERE id = @id AND state = 'cancelled'
  AND (slot_granted_at IS NULL AND sqlc.narg(slot_granted_at)::timestamptz IS NOT NULL
    OR checkout_began_at IS NULL AND sqlc.narg(checkout_began_at)::timestamptz IS NOT NULL
    OR checkout_ended_at IS NULL AND sqlc.narg(checkout_ended_at)::timestamptz IS NOT NULL
    OR checkout_files IS NULL AND sqlc.narg(checkout_files)::bigint IS NOT NULL
    OR checkout_bytes IS NULL AND sqlc.narg(checkout_bytes)::bigint IS NOT NULL
    OR sandbox_prepared_at IS NULL AND sqlc.narg(sandbox_prepared_at)::timestamptz IS NOT NULL
    OR image_ready_at IS NULL AND sqlc.narg(image_ready_at)::timestamptz IS NOT NULL
    OR network_created_at IS NULL AND sqlc.narg(network_created_at)::timestamptz IS NOT NULL
    OR container_created_at IS NULL AND sqlc.narg(container_created_at)::timestamptz IS NOT NULL
    OR sandbox_created_at IS NULL AND sqlc.narg(sandbox_created_at)::timestamptz IS NOT NULL
    OR command_started_at IS NULL AND sqlc.narg(command_started_at)::timestamptz IS NOT NULL
    OR command_ended_at IS NULL AND sqlc.narg(command_ended_at)::timestamptz IS NOT NULL
    OR sandbox_removed_at IS NULL AND sqlc.narg(sandbox_removed_at)::timestamptz IS NOT NULL
    OR log_bytes IS NULL AND sqlc.narg(log_bytes)::bigint IS NOT NULL);
-- name: OpenRunsAmong :many
-- The runs among ids of the project that are still open (design B68, B117: their base is their
-- workspace commit and is never retired): one indexed read of the few ids beyond the newest bases.
SELECT id FROM runs
WHERE project_id = @project_id AND id = ANY(@ids::uuid[]) AND state IN ('waiting', 'queued', 'running');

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
  AND runs.command IS NOT DISTINCT FROM sqlc.narg(command)::text[] AND runs.units IS NOT DISTINCT FROM sqlc.narg(units)::jsonb
  AND runs.shard_index IS NOT DISTINCT FROM sqlc.narg(shard_index)::integer AND runs.shard_total IS NOT DISTINCT FROM sqlc.narg(shard_total)::integer
  AND runs.kind = @kind AND runs.timeout_seconds = @timeout_seconds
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
    server_version = @server_version, finished_at = clock_timestamp()
WHERE runs.id = @id AND runs.state = 'queued'
  AND @answered_from::uuid = (
    SELECT judged.id FROM runs AS judged
    WHERE judged.project_id = @project_id AND judged.tree_hash = @tree_hash AND judged.image_digest = @image_digest
      AND judged.workspace_commit = @workspace_commit AND judged.execution_policy = @execution_policy
      AND judged.state = 'finished' AND judged.verdict IN ('green', 'red') AND judged.answered_from IS NULL
      AND judged.command IS NOT DISTINCT FROM sqlc.narg(command)::text[] AND judged.units IS NOT DISTINCT FROM sqlc.narg(units)::jsonb
      AND judged.shard_index IS NOT DISTINCT FROM sqlc.narg(shard_index)::integer AND judged.shard_total IS NOT DISTINCT FROM sqlc.narg(shard_total)::integer
      AND judged.kind = @kind AND judged.timeout_seconds = @timeout_seconds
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
-- statement checks the source's age, or of a run whose push is about to be kept (B167): a move
-- that holds the row (a cancel) is waited for first.
SELECT state FROM runs WHERE id = @id FOR NO KEY UPDATE;

-- name: KeepSourceFiles :one
-- Holds the files of an answer's source against housekeeping (design B74, B75) for the answer's
-- transaction: the source's row of run_files FOR SHARE, which the mark's FOR UPDATE SKIP LOCKED
-- passes by, as the removal over the files' total does (B144); it answers whether the files are
-- still kept. An answer waits for a mark that holds the
-- row, and then finds it marked.
SELECT (pruned_at IS NULL AND blobs_removed_at IS NULL)::boolean AS kept FROM run_files WHERE run_id = @id FOR SHARE;

-- name: RecordSourceEnd :exec
-- Records the end of an answer's source in run_files when the backfill has not yet (B75), so the
-- answer can hold its row.
INSERT INTO run_files (run_id, ended_at)
SELECT id, coalesce(finished_at, cancelled_at) FROM runs WHERE id = @id AND state IN ('finished', 'cancelled')
ON CONFLICT (run_id) DO NOTHING;

-- name: ListAgentRunsEndedSince :many
-- The agents' runs that ended since a time (B89): their logs' copies may still take the last
-- fence's bytes. A page at a time, the oldest ends first, after the run (after_ended_at, after_id)
-- the previous page ended with.
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.agent_id IS NOT NULL AND runs.state IN ('finished', 'cancelled')
  AND coalesce(runs.finished_at, runs.cancelled_at) >= @since::timestamptz
  AND (coalesce(runs.finished_at, runs.cancelled_at), runs.id) > (@after_ended_at::timestamptz, @after_id::uuid)
ORDER BY coalesce(runs.finished_at, runs.cancelled_at), runs.id
LIMIT @maximum;

-- name: ListRunningOfAgent :many
-- The running runs of an agent, oldest first (B83, B86): what its welcome delivers again, at most maximum.
SELECT sqlc.embed(runs), projects.name AS project, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id LEFT JOIN run_files ON run_files.run_id = runs.id
WHERE runs.state = 'running' AND runs.agent_id = @agent_id
ORDER BY runs.started_at, runs.id
LIMIT @maximum;

-- name: SetRunImageDigest :exec
UPDATE runs SET image_digest = @image_digest WHERE id = @id AND state = 'running';

-- name: InsertPartRun :exec
-- One part of a split run, queued in the transaction that begins it (design B136), with a UUIDv7
-- ascending in the declared order, so the queue keeps it.
INSERT INTO runs (id, project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, tree_hash,
    tree_files, tree_bytes, tree_submodules, requested_by, fresh, parent_run, part, shard_index, shard_total, part_files, queued_at, first_in_project, last_of_all)
VALUES (@id, @project_id, @recipe, @command, @timeout_seconds, @kind, @image, 'queued', @commit_hash, @tree_hash,
    @tree_files, @tree_bytes, @tree_submodules, @requested_by, @fresh, @parent_run, @part, @shard_index, @shard_total, @part_files, clock_timestamp(), @first_in_project, @last_of_all);

-- name: ListPartRuns :many
-- A split run's parts in declared order (design B136), on the index runs_parts.
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.parent_run = @parent_run::uuid
ORDER BY runs.id
LIMIT 64; -- a recipe's parts make at most 64 runs (B135)

-- name: ListRunsByID :many
-- The runs of the ids, for a batch of split runs due (design B138).
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.id = ANY(@ids::uuid[])
ORDER BY runs.id
LIMIT 100; -- one batch of split runs

-- name: ListPartRunsOf :many
-- The parts of a batch of split runs, each one's in declared order, on the index runs_parts.
SELECT sqlc.embed(runs), projects.name AS project, requester.name AS requested_by_name, agent.name AS agent_name, run_files.pruned_at AS files_pruned_at
FROM runs JOIN projects ON projects.id = runs.project_id JOIN api_keys requester ON requester.id = runs.requested_by
    LEFT JOIN run_files ON run_files.run_id = runs.id
    LEFT JOIN api_keys agent ON agent.id = runs.agent_id
WHERE runs.parent_run = ANY(@parent_runs::uuid[])
ORDER BY runs.parent_run, runs.id
LIMIT 6400; -- 100 split runs of at most 64 parts each (B135)

-- name: MarkPartMerged :execrows
-- A part's end is in its split run's log (design B138): once, after the block is written.
UPDATE runs SET part_merged_at = clock_timestamp()
WHERE id = @id AND parent_run IS NOT NULL AND part_merged_at IS NULL AND state IN ('finished', 'cancelled');

-- name: ListSplitRunsDue :many
-- The split runs a start and a resynchronisation look at again (design B138): every running one,
-- and every ended one that still has an open part, one page after the id after.
SELECT due.id, due.state FROM (
    SELECT id, state FROM runs WHERE state = 'running' AND parts IS NOT NULL
    UNION
    SELECT parent.id, parent.state FROM runs AS part JOIN runs AS parent ON parent.id = part.parent_run
    WHERE part.state IN ('waiting', 'queued', 'running') AND parent.state IN ('finished', 'cancelled')
) AS due
WHERE due.id > @after::uuid
ORDER BY due.id
LIMIT @maximum;

-- name: LockRun :one
-- A run's row locked until the transaction ends. It comes before the rows of its assignments
-- and units (B143): their ends, their handing out and a cancel take turns, so none deadlocks
-- another and the last end sees that it is the last. No key lock: what only refers to the run
-- does not wait.
SELECT id FROM runs WHERE id = @id FOR NO KEY UPDATE;

-- name: LockRuns :many
-- LockRun of several runs, in the order of their ids.
SELECT id FROM runs WHERE id = ANY(@ids::uuid[]) ORDER BY id FOR NO KEY UPDATE;

-- name: SetRunPlan :exec
-- The hash of a units run's plan as it was checked at its queue (B120).
UPDATE runs SET plan_sha256 = @plan_sha256 WHERE id = @id;

-- name: SetRunSkippedPackages :exec
-- How many packages of a units run its build left no unit of: without tests, and excluded by
-- their constraints (B120).
UPDATE runs SET untested_packages = @untested, excluded_packages = @excluded WHERE id = @id;

-- name: GetRunPlan :one
SELECT plan_sha256 FROM runs WHERE id = @id;

-- name: SetRunFirstFailure :exec
-- A run's first red unit, written by the decision that makes it (B124): never twice.
UPDATE runs SET first_failure = @first_failure WHERE id = @id AND first_failure IS NULL;

-- name: GetRunFirstFailure :one
SELECT first_failure FROM runs WHERE id = @id;

-- name: LockRunLine :exec
-- Orders, until the transaction ends, the queueing of the runs of one line (B142): it is taken
-- before any run's row is locked, so two of them never wait for each other, and what one reads of
-- the line after it includes every queue that held it before.
SELECT pg_advisory_xact_lock(hashtextextended(@line_key::text, 0));

-- name: GetNewerQueuedRun :one
-- A newer run of the line that was ever queued (B142), so the older one that is queued now is the
-- one replaced, however the newer one has fared since. A run refused at its intake keeps no line
-- (ForgetRunLine). Run ids are UUIDv7s of the request's time, so newer is greater.
SELECT id FROM runs
WHERE id > @older AND requested_by = @requested_by AND project_id = @project_id AND recipe = @recipe
    AND line = @line::text AND queued_at IS NOT NULL
ORDER BY id DESC
LIMIT 1;

-- name: LockSplitRunsOfLine :exec
-- Holds the older split runs of a line until the transaction ends (B142), before any of their
-- parts is locked. The one order of a transaction that locks more than one of these: the
-- answer's key (advisory), then the split run's row, then its parts' rows by id, then run_files
-- and run_blobs; a part's end or answer takes its own part's row and never asks for the split
-- run's but for a key share, which its second write of the row takes and an answer's insert of a
-- source's run_files takes of that run. So these rows are held FOR NO KEY UPDATE, which lets a
-- key share pass; no key of runs is ever changed.
SELECT id FROM runs AS older
WHERE older.state = 'running' AND older.parts IS NOT NULL
    AND older.requested_by = @requested_by AND older.project_id = @project_id AND older.recipe = @recipe
    AND older.line = @line::text AND older.id < @newer
ORDER BY older.id
FOR NO KEY UPDATE;

-- name: LockPartsOfLine :exec
-- Holds the parts of the older split runs of a line that have not started until the transaction
-- ends (B142), so none of them starts between SupersedeRuns seeing none started and their end. A
-- part that runs or ended is not held: it never is queued again.
SELECT part.id FROM runs AS older JOIN runs AS part ON part.parent_run = older.id
WHERE older.state = 'running' AND older.parts IS NOT NULL
    AND older.requested_by = @requested_by AND older.project_id = @project_id AND older.recipe = @recipe
    AND older.line = @line::text AND older.id < @newer
    AND part.state IN ('waiting', 'queued')
ORDER BY part.id
FOR NO KEY UPDATE OF part;

-- name: ForgetRunLine :exec
-- A run refused at its intake replaces no other run and is taken for none that did (B142).
UPDATE runs SET line = NULL WHERE id = @id;

-- name: SupersedeRuns :many
-- The runs a newer one of their line replaces as it is queued (B142): a page of the older runs of
-- its requester, project, recipe and line that have not started. A split run runs from its queue
-- on, and has started once one of its parts has.
UPDATE runs SET state = 'cancelled', summary = @summary, cancelled_at = clock_timestamp()
WHERE id IN (
    SELECT older.id FROM runs AS older
    WHERE (older.state IN ('waiting', 'queued') OR older.state = 'running' AND older.parts IS NOT NULL
            AND NOT EXISTS (
                SELECT 1 FROM runs AS part
                WHERE part.parent_run = older.id AND (part.state = 'running' OR part.started_at IS NOT NULL)
            ))
        AND older.requested_by = @requested_by AND older.project_id = @project_id AND older.recipe = @recipe
        AND older.line = @line::text AND older.id < @newer
    ORDER BY older.id
    LIMIT @maximum
    FOR NO KEY UPDATE
)
RETURNING id, (parts IS NOT NULL)::boolean AS split;

-- name: CancelOpenParts :exec
-- The open parts of a split run that was replaced before any of them started (B138, B142).
UPDATE runs SET state = 'cancelled', summary = @summary, cancelled_at = clock_timestamp()
WHERE parent_run = @parent_run::uuid AND state IN ('waiting', 'queued');

-- name: ListPartBlobs :many
-- The files of the named parts of a split run, which a follower (design B168) or the closing part
-- (B140) is given.
SELECT run_blobs.run_id, run_blobs.name, run_blobs.sha256, run_blobs.bytes, run_blobs.executable
FROM run_blobs JOIN runs ON runs.id = run_blobs.run_id
WHERE runs.parent_run = @parent::uuid AND runs.part = ANY (@parts::text[]) AND NOT run_blobs.transient
LIMIT @maximum;

-- name: SetRunFilesManifest :exec
-- What a run's files were when it ended (design B140).
UPDATE runs SET files_manifest = @manifest::text WHERE id = @id;

-- name: ListRunBlobNames :many
-- A run's files, which a source of an answer must still have (design B140).
SELECT name, sha256, bytes, executable FROM run_blobs WHERE run_id = @run_id AND NOT transient
LIMIT @maximum;

-- name: PutPartInputs :exec
-- The files a follower (design B168) or the closing part (B140) is given, in one statement under
-- the split run's lock (DAT-013). A follower's are transient: they go once it ended, and are no
-- files of its own for the closing part or for a run answered from it.
INSERT INTO run_blobs (run_id, name, sha256, bytes, executable, transient)
SELECT @run_id, unnest(@names::text[]), unnest(@hashes::text[]), unnest(@sizes::bigint[]), unnest(@executables::boolean[]), @transient::boolean;

-- name: ListShardCountsOfTree :many
-- How many shards each of the parts ran in when its command last judged the tree (design B135),
-- as long as that run is kept. A split run of which a shard of the part timed out or was killed
-- for memory does not count. commands maps a part's name to its command, trees to the tree its
-- run is keyed by (design B141).
SELECT DISTINCT ON (judged.part) judged.part::text AS part, coalesce(judged.shard_total, 1)::integer AS shards
FROM runs AS judged
WHERE judged.project_id = @project_id AND judged.recipe = @recipe AND judged.part = ANY (@parts::text[])
    AND to_jsonb(judged.command) = @commands::jsonb -> judged.part
    AND judged.tree_hash = ANY (@tree_hashes::text[]) AND judged.tree_hash = @trees::jsonb ->> judged.part
    AND judged.parent_run IS NOT NULL AND judged.state = 'finished'
    AND judged.verdict IN ('green', 'red') AND judged.answered_from IS NULL AND judged.judged_order IS NOT NULL
    AND NOT EXISTS (
        SELECT 1 FROM runs AS shard
        WHERE shard.parent_run = judged.parent_run AND shard.part = judged.part
            AND (shard.timed_out OR shard.summary = @killed_for_memory::text)
    )
ORDER BY judged.part, judged.judged_order DESC
LIMIT 32;

-- name: ListShardTimings :many
-- Of each of the parts, its newest split runs that say how long a shard count takes (design
-- B135): every shard executed green. They are grouped
-- from the part's newest executed shards alone, on the index runs_part_history, so the read does
-- not grow with the record. The command is compared after that cut: compared within it, the
-- planner expects few rows and reads the whole table instead.
SELECT wanted.part::text AS part, split.shards, split.longest_seconds
FROM unnest(@parts::text[]) AS wanted (part)
CROSS JOIN LATERAL (
    SELECT coalesce(newest.shard_total, 1)::integer AS shards,
        coalesce(max(extract(epoch FROM newest.finished_at - newest.started_at)), 0)::float8 AS longest_seconds,
        max(newest.finished_at) AS ended_at
    FROM (
        SELECT parent_run, shard_total, state, verdict, started_at, finished_at, command
        FROM runs
        WHERE runs.project_id = @project_id AND runs.recipe = @recipe AND runs.part = wanted.part
            AND runs.parent_run IS NOT NULL
            AND runs.answered_from IS NULL AND runs.finished_at > now() - make_interval(days => @days::integer)
        ORDER BY runs.finished_at DESC
        LIMIT 1600 -- 50 split runs of at most 32 shards
    ) AS newest
    WHERE to_jsonb(newest.command) = @commands::jsonb -> wanted.part
    GROUP BY newest.parent_run, newest.shard_total
    HAVING count(*) = coalesce(newest.shard_total, 1)
        AND bool_and(newest.state = 'finished' AND newest.verdict = 'green' AND newest.started_at IS NOT NULL)
    ORDER BY ended_at DESC
    LIMIT @maximum::integer
) AS split
ORDER BY wanted.part, split.ended_at DESC
LIMIT 1600;

-- name: ListShardFailures :many
-- Of each of the parts, the highest count of which a shard of its present command timed out or
-- was killed for memory (design B135), for as long as that run is kept: one row from the index
-- runs_part_failed, whose condition this one repeats word for word.
SELECT wanted.part::text AS part, failed.shards
FROM unnest(@parts::text[]) AS wanted (part)
CROSS JOIN LATERAL (
    SELECT coalesce(shard_total, 1)::integer AS shards
    FROM runs
    WHERE runs.project_id = @project_id AND runs.recipe = @recipe AND runs.part = wanted.part
        AND runs.parent_run IS NOT NULL AND (runs.timed_out OR runs.summary = 'killed for memory')
        AND to_jsonb(runs.command) = @commands::jsonb -> wanted.part
    ORDER BY runs.shard_total DESC NULLS LAST
    LIMIT 1
) AS failed
LIMIT 32;

-- name: GetProjectMaximumRunning :one
-- The project's limit of runs at once (design B139), which bounds a part's shards too (B135).
SELECT maximum_running FROM projects WHERE id = @id;

-- name: AnnounceWaitingRun :exec
-- A write that changes nothing but notifies the live reads of a waiting run (B113): what they
-- answer of it besides its row changed.
UPDATE runs SET id = id WHERE id = @id AND state = 'waiting';

-- name: AnnounceQueuedRun :exec
-- A write that changes nothing but notifies the live reads of a queued run: a run moved off an
-- agent is offered again by it (B176).
UPDATE runs SET id = id WHERE id = @id AND state = 'queued';

-- name: ListBlockingProjects :many
-- The projects with work on its way that holds back the work that goes last (design B174): a run
-- that does not go last and is queued or runs split, each for at most busy_seconds, runs with
-- units, for at most units_seconds after its start, or waits for its source, for at most
-- waiting_seconds. Through runs_open_state.
SELECT DISTINCT projects.name
FROM runs JOIN projects ON projects.id = runs.project_id
WHERE runs.state IN ('waiting', 'queued', 'running') AND NOT runs.last_of_all
  AND (runs.state = 'queued' AND coalesce(runs.queued_at, runs.created_at) > now() - make_interval(secs => @busy_seconds::double precision)
    OR runs.state = 'running' AND runs.parts IS NOT NULL
      AND coalesce(runs.started_at, runs.created_at) > now() - make_interval(secs => @busy_seconds::double precision)
    OR runs.state = 'running' AND runs.units IS NOT NULL
      AND coalesce(runs.started_at, runs.created_at) > now() - make_interval(secs => @units_seconds::double precision)
    OR runs.state = 'waiting' AND runs.created_at > now() - make_interval(secs => @waiting_seconds::double precision))
ORDER BY projects.name
LIMIT @maximum;
