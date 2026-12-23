package repository_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/actor"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/secret"
	"github.com/govengers/builder/internal/testapplication"
)

// agentKey creates an agent's key.
func agentKey(t *testing.T, repositories *testapplication.Repositories) uuid.UUID {
	t.Helper()
	issued, err := secret.Generate(secret.PrefixAPIKey)
	require.NoError(t, err)
	key, err := repositories.Keys.Create(asAdmin(t, repositories.Keys), model.NewAPIKey{Name: "agent-" + uuid.NewString()[:8], Role: model.RoleAgent}, issued.Hash)
	require.NoError(t, err)
	return key.ID
}

// assigned assigns a queued run to agent's session: a new one of the project "builder", which it
// creates first when there is none.
func assigned(t *testing.T, repositories *testapplication.Repositories, agent, session uuid.UUID) *model.Run {
	t.Helper()
	run := queuedOf(t, repositories)
	moved, err := repositories.Runs.Move(t.Context(), run.ID, "assign", func(current model.Run) (model.Run, error) {
		return current.Assigned(model.Take{Agent: agent, Session: session, Taken: time.Now()})
	})
	require.NoError(t, err)
	return moved
}

// queuedOf answers a new queued run of the project "builder", which it creates first when there
// is none.
func queuedOf(t *testing.T, repositories *testapplication.Repositories) *model.Run {
	t.Helper()
	if _, err := repositories.Projects.ByName(t.Context(), "builder"); err != nil {
		return queuedRun(t, repositories)
	}
	run, err := repositories.Runs.ByID(t.Context(), anotherQueuedRun(t, repositories))
	require.NoError(t, err)
	return run
}

// An M3 run's assignment is its own row with the run's id (B123, B130): the assign writes it at
// fence 1, held by the agent's session, and a read of the run carries it.
func TestAnAssignmentIsWrittenWithTheRunsMove(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	agent, session := agentKey(t, repositories), uuid.New()

	run := assigned(t, repositories, agent, session)

	require.Equal(t, model.RunStateRunning, run.State)
	require.Equal(t, &agent, run.AgentID)
	require.NotNil(t, run.Assignment)
	require.Equal(t, model.Assignment{
		ID: run.ID, Run: run.ID, Kind: model.AssignmentKindCommand, Agent: agent, Session: session, Fence: 1,
		State: model.AssignmentStateAssigned, AssignedAt: run.Assignment.AssignedAt,
	}, *run.Assignment)
	require.True(t, run.TakenBy(session))
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, run.Assignment, read.Assignment)
}

// finished reports the run's verdict as its agent does under fence (B83).
func finished(t *testing.T, repositories *testapplication.Repositories, run *model.Run, fence int64) (*model.Run, error) {
	t.Helper()
	exit := 0
	reported := time.Now()
	return repositories.Runs.Move(t.Context(), run.ID, "finish", func(current model.Run) (model.Run, error) {
		return current.FinishedOn(model.AgentVerdict{
			Agent: *run.AgentID, Fence: fence, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit, Summary: "all green"},
			Digest: "sha256:" + strings.Repeat("a", 64), Stages: model.Stages{Delivered: &reported, Reported: &reported}, LogBytes: 42,
		})
	})
}

// The agent's verdict finishes the assignment with its outcome, its log's length and the times
// the leader saw, and the run is its copy, in one transaction (B83, B130).
func TestAVerdictFinishesTheAssignmentAndTheRunIsItsCopy(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())

	ended, err := finished(t, repositories, run, 1)

	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State)
	assignment := ended.Assignment
	require.Equal(t, model.AssignmentStateFinished, assignment.State)
	require.NotNil(t, assignment.EndedAt)
	require.Equal(t, model.VerdictGreen, assignment.Outcome.Verdict)
	require.Equal(t, 0, *assignment.Outcome.ExitCode)
	require.Equal(t, "all green", assignment.Outcome.Summary)
	require.Equal(t, int64(42), *assignment.LogBytes)
	require.Equal(t, ended.ImageDigest, assignment.ImageDigest)
	require.NotNil(t, assignment.Delivered)
	require.NotNil(t, assignment.Reported)
	require.Equal(t, assignment.Outcome.Verdict, ended.Verdict, "the run is the assignment's copy")
	require.Equal(t, assignment.LogBytes, ended.Stages.LogBytes)
}

// A red by timeout is kept with the run and with its assignment, and read back (B132).
func TestATimeoutIsKeptWithTheRunAndItsAssignment(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	reported := time.Now()

	_, err := repositories.Runs.Move(t.Context(), run.ID, "finish", func(current model.Run) (model.Run, error) {
		return current.FinishedOn(model.AgentVerdict{
			Agent: *run.AgentID, Fence: 1, Outcome: model.TimedOut(time.Minute), Digest: "sha256:" + strings.Repeat("a", 64),
			Stages: model.Stages{Delivered: &reported, Reported: &reported},
		})
	})
	require.NoError(t, err)

	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.True(t, read.TimedOut)
	require.True(t, read.Assignment.Outcome.TimedOut)
}

// The database holds only a red run as one its timeout ended (B132).
func TestOnlyARedVerdictIsStoredAsATimeout(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	_, err := finished(t, repositories, run, 1) // green
	require.NoError(t, err)

	for _, statement := range []string{
		"UPDATE runs SET timed_out = true WHERE id = $1",
		"UPDATE assignments SET timed_out = true WHERE id = $1",
	} {
		_, err := pool.Exec(t.Context(), statement, run.ID)
		require.ErrorContains(t, err, "_timed_out_red", statement)
	}
}

// A verdict under another fence, or of another agent, finishes nothing (B83).
func TestAVerdictOfAnotherFenceFinishesNothing(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())

	_, err := finished(t, repositories, run, 2)

	require.ErrorIs(t, err, model.ErrConflict)
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateAssigned, read.Assignment.State)
}

// A move decided on an assignment that changed before its write is decided again on the one
// that won, never written over it (B62, B83): here the assignment took a newer fence meanwhile.
func TestAMoveOnAnAssignmentThatChangedMeanwhileIsDecidedAgain(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	changed := false

	_, err := repositories.Runs.Move(t.Context(), run.ID, "finish", func(current model.Run) (model.Run, error) {
		if !changed { // another writer raises the fence after this move read the run
			changed = true
			_, err := pool.Exec(t.Context(), "UPDATE assignments SET fence = 2 WHERE id = $1", run.ID)
			require.NoError(t, err)
		}
		exit := 0
		return current.FinishedOn(model.AgentVerdict{Agent: *run.AgentID, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}})
	})

	require.ErrorIs(t, err, model.ErrConflict, "decided again on fence 2, the verdict of fence 1 is refused")
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, read.State, "nothing written")
	require.Equal(t, model.AssignmentStateAssigned, read.Assignment.State)
}

// The leader's end of a run without its agent's verdict gives its assignment up: the agent lost
// (an errored summary), and a cancel (B85, B86).
func TestARunEndedByTheLeaderGivesItsAssignmentUp(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	lost := assigned(t, repositories, agent, uuid.New())
	cancelled := assigned(t, repositories, agent, uuid.New())

	seen := time.Now().UTC().Truncate(time.Microsecond)
	givenUp, err := repositories.Runs.Move(t.Context(), lost.ID, "giveUp", func(current model.Run) (model.Run, error) {
		return current.GivenUpOn(model.GiveUp{Agent: agent, Fence: 1, Summary: model.SummaryLostAgent, Seen: model.Stages{Delivered: &seen}})
	})
	require.NoError(t, err)
	admin := asAdmin(t, repositories.Keys)
	caller, err := actor.Caller(admin)
	require.NoError(t, err)
	stopped, err := repositories.Runs.Move(admin, cancelled.ID, "cancel", func(current model.Run) (model.Run, error) {
		return current.Cancelled(caller)
	})
	require.NoError(t, err)

	require.Equal(t, model.AssignmentStateGivenUp, givenUp.Assignment.State)
	require.Equal(t, model.Outcome{Verdict: model.VerdictErrored, Summary: model.SummaryLostAgent}, givenUp.Assignment.Outcome)
	require.NotNil(t, givenUp.Assignment.EndedAt)
	require.Equal(t, seen, givenUp.Assignment.Delivered.UTC(), "what the leader saw of it stays")
	require.Equal(t, seen, givenUp.Stages.Delivered.UTC(), "the run is its copy")
	require.Equal(t, model.RunStateCancelled, stopped.State)
	require.Equal(t, model.AssignmentStateGivenUp, stopped.Assignment.State)
	require.NotNil(t, stopped.Assignment.EndedAt)
}

// The runs agents took before the table get their assignments from their own columns, in
// batches (00042): one per run, its id the run's; a run no agent took gets none, and a run
// that has one keeps it.
func TestTheAssignmentsOfEarlierAgentRunsAreFilledIn(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	template := queuedOf(t, repositories)
	kept := assigned(t, repositories, agent, uuid.New())
	// 2500 runs as a server before 00041 wrote them: running, finished and cancelled on the agent,
	// and some no agent took
	_, err := pool.Exec(t.Context(), `
		INSERT INTO runs (project_id, recipe, command, timeout_seconds, kind, image, state, commit_hash, requested_by, queued_at,
		    started_at, finished_at, cancelled_at, verdict, exit_code, summary, agent_id, agent_session, assignment_fence,
		    delivered_at, reported_at, log_bytes)
		SELECT project_id, recipe, command, timeout_seconds, kind, image,
		       CASE g % 4 WHEN 0 THEN 'running' WHEN 1 THEN 'finished' WHEN 2 THEN 'cancelled' ELSE 'queued' END,
		       commit_hash, requested_by, queued_at, CASE WHEN g % 4 < 3 THEN now() END,
		       CASE WHEN g % 4 = 1 THEN now() END, CASE WHEN g % 4 = 2 THEN now() END,
		       CASE WHEN g % 4 = 1 THEN 'red' END, CASE WHEN g % 4 = 1 THEN 1 END, CASE WHEN g % 4 = 1 THEN 'one red' ELSE '' END,
		       CASE WHEN g % 4 < 3 THEN $2::uuid END, CASE WHEN g % 4 < 3 THEN gen_random_uuid() END, CASE WHEN g % 4 < 3 THEN 1 ELSE 0 END,
		       CASE WHEN g % 4 = 1 THEN now() END, CASE WHEN g % 4 = 1 THEN now() END, CASE WHEN g % 4 = 1 THEN 7 END
		FROM runs, generate_series(1, 2500) AS g WHERE id = $1`, template.ID, agent)
	require.NoError(t, err)
	var raised uuid.UUID // one run's fence raised past 1, which the backfill keeps
	require.NoError(t, pool.QueryRow(t.Context(), `
		UPDATE runs SET assignment_fence = 2
		WHERE id = (SELECT id FROM runs WHERE agent_session IS NOT NULL AND state = 'running' LIMIT 1) RETURNING id`).Scan(&raised))

	backfill(t, pool)

	var filled, running, finishedRed, givenUp, foreign int
	require.NoError(t, pool.QueryRow(t.Context(), `
		SELECT count(*), count(*) FILTER (WHERE a.state = 'assigned' AND r.state = 'running'),
		       count(*) FILTER (WHERE a.state = 'finished' AND a.verdict = 'red' AND a.exit_code = 1 AND a.summary = 'one red'
		                        AND a.log_bytes = 7 AND a.delivered_at IS NOT NULL AND a.ended_at IS NOT NULL),
		       count(*) FILTER (WHERE a.state = 'given_up' AND a.ended_at IS NOT NULL),
		       count(*) FILTER (WHERE a.agent_id <> r.agent_id OR a.agent_session <> r.agent_session OR a.fence <> r.assignment_fence OR a.run_id <> r.id)
		FROM assignments a JOIN runs r ON r.id = a.id WHERE a.id <> $1`, kept.ID).Scan(&filled, &running, &finishedRed, &givenUp, &foreign))
	require.Equal(t, 1875, filled, "one per run an agent took, none for the queued ones")
	require.Equal(t, 625, running)
	require.Equal(t, 625, finishedRed)
	require.Equal(t, 625, givenUp)
	require.Zero(t, foreign, "each from its own run's columns")
	var raisedFence int64
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT fence FROM assignments WHERE id = $1", raised).Scan(&raisedFence))
	require.Equal(t, int64(2), raisedFence, "a raised fence is kept")
	read, err := repositories.Runs.ByID(t.Context(), kept.ID)
	require.NoError(t, err)
	require.Equal(t, kept.Assignment, read.Assignment, "an assignment that existed is kept")

	backfill(t, pool) // taken again, it inserts nothing twice
	var again int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM assignments").Scan(&again))
	require.Equal(t, filled+1, again)
}

// backfill runs 00042's statement as goose runs the NO TRANSACTION file: outside a transaction.
func backfill(t *testing.T, pool interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
},
) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join("..", "database", "migrations", "*_assignments_backfill.sql"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	content, err := os.ReadFile(files[0])
	require.NoError(t, err)
	_, statement, found := strings.Cut(string(content), "-- +goose StatementBegin\n")
	require.True(t, found)
	statement, _, found = strings.Cut(statement, "-- +goose StatementEnd")
	require.True(t, found)
	_, err = pool.Exec(t.Context(), statement)
	require.NoError(t, err)
}

// The runs' first assignments are read by their runs through an index, never a scan.
func TestTheRunsAssignmentsAreReadThroughTheirKey(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := assigned(t, repositories, agent, uuid.New())
	_, err := pool.Exec(t.Context(), `
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict)
		SELECT gen_random_uuid(), $1, 'unit', 'example.com/unit/' || g, 1, $2, gen_random_uuid(), 1, 'finished', now(), now(), 'green'
		FROM generate_series(1, 30000) AS g`, run.ID, agent)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "ANALYZE assignments")
	require.NoError(t, err)

	plan := explain(t, pool, "EXPLAIN SELECT * FROM assignments WHERE run_id = ANY($1::uuid[]) AND kind IN ('command', 'build')", []uuid.UUID{run.ID, uuid.New()})

	require.Regexp(t, `assignments_run|assignments_one_per_attempt`, plan)
	require.NotContains(t, plan, "Seq Scan", plan)
}

// What a start and a resume ask for, the assignments ended a moment ago, is read through an index,
// however many ended before.
func TestTheAssignmentsEndedSinceAreReadThroughAnIndex(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := assigned(t, repositories, agent, uuid.New())
	_, err := pool.Exec(t.Context(), `
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at, ended_at, verdict)
		SELECT gen_random_uuid(), $1, 'unit', 'example.com/unit/' || g, 1, $2, gen_random_uuid(), 1, 'finished',
			now() - interval '1 day', now() - interval '1 hour' - g * interval '1 second', 'green'
		FROM generate_series(1, 30000) AS g`, run.ID, agent)
	require.NoError(t, err)
	_, err = pool.Exec(t.Context(), "ANALYZE assignments")
	require.NoError(t, err)

	plan := explain(t, pool, `EXPLAIN SELECT * FROM assignments WHERE state <> 'assigned' AND kind <> 'command' AND ended_at >= $1
		AND (ended_at, id) > ($2, $3) ORDER BY ended_at, id LIMIT 100`, time.Now().Add(-time.Minute), time.Time{}, uuid.Nil)

	require.Contains(t, plan, "assignments_ended")
	require.NotContains(t, plan, "Seq Scan", plan)
}

// Every assignment of a run names the run's one agent (B123): a move that gives it another agent
// is refused and writes nothing.
func TestAnAssignmentOfAnotherAgentThanTheRunsIsRefused(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	agent, other := agentKey(t, repositories), agentKey(t, repositories)
	run := assigned(t, repositories, agent, uuid.New())

	_, err := repositories.Runs.Move(t.Context(), run.ID, "reassign", func(current model.Run) (model.Run, error) {
		moved := current
		moved.State = model.RunStateFinished
		moved.Verdict = model.VerdictErrored
		reassigned := *current.Assignment
		reassigned.Agent, reassigned.Fence = other, current.Fence()+1
		moved.Assignment = &reassigned
		return moved, nil
	})

	require.ErrorIs(t, err, model.ErrInvalid)
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, agent, read.Assignment.Agent)
	require.Equal(t, model.RunStateRunning, read.State, "nothing written")
}

// A running run a server before 00041 took after the migration (a rollback and its roll forward)
// has no assignment: the leader's start adopts it from the run's own columns, once, so its
// verdict ends it (B83).
func TestARunningRunWithoutItsAssignmentIsAdopted(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent, session := agentKey(t, repositories), uuid.New()
	run := queuedOf(t, repositories)
	_, err := pool.Exec(t.Context(), `UPDATE runs SET state = 'running', started_at = now(), agent_id = $2, agent_session = $3,
		assignment_fence = 1 WHERE id = $1`, run.ID, agent, session) // as the release before 00041 assigns
	require.NoError(t, err)
	old, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Nil(t, old.Assignment)

	adopted, err := repositories.Runs.AdoptRunningAssignments(t.Context())

	require.NoError(t, err)
	require.Equal(t, int64(1), adopted)
	again, err := repositories.Runs.AdoptRunningAssignments(t.Context())
	require.NoError(t, err)
	require.Zero(t, again, "adopted once")
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.True(t, read.TakenBy(session))
	require.Equal(t, int64(1), read.Fence())
	ended, err := finished(t, repositories, read, 1)
	require.NoError(t, err)
	require.Equal(t, model.RunStateFinished, ended.State, "its verdict ends it")
}

// A move that expects an assignment whose row is gone writes none anew: it is decided again on
// the record, which no longer holds it (B83).
func TestAMoveOnAnAssignmentThatIsGoneWritesNoneAnew(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	removed := false

	_, err := repositories.Runs.Move(t.Context(), run.ID, "finish", func(current model.Run) (model.Run, error) {
		if !removed { // the row goes after this move read the run
			removed = true
			_, err := pool.Exec(t.Context(), "DELETE FROM assignments WHERE id = $1", run.ID)
			require.NoError(t, err)
		}
		exit := 0
		return current.FinishedOn(model.AgentVerdict{Agent: *run.AgentID, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}})
	})

	require.ErrorIs(t, err, model.ErrConflict)
	var rows int
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT count(*) FROM assignments WHERE id = $1", run.ID).Scan(&rows))
	require.Zero(t, rows, "no assignment written anew")
}

// A move decided on an assignment that another writer ended before its write is decided again:
// the guard holds the state the move saw, not the fence alone (B83).
func TestAMoveOnAnAssignmentEndedMeanwhileIsDecidedAgain(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	run := assigned(t, repositories, agentKey(t, repositories), uuid.New())
	ended := false

	_, err := repositories.Runs.Move(t.Context(), run.ID, "finish", func(current model.Run) (model.Run, error) {
		if !ended { // another writer gives the assignment up, same fence, after this move read it
			ended = true
			_, err := pool.Exec(t.Context(), `UPDATE assignments SET state = 'given_up', ended_at = now(), verdict = 'errored',
				summary = 'lost the agent' WHERE id = $1`, run.ID)
			require.NoError(t, err)
		}
		exit := 0
		return current.FinishedOn(model.AgentVerdict{Agent: *run.AgentID, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: &exit}})
	})

	require.ErrorIs(t, err, model.ErrConflict)
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateGivenUp, read.Assignment.State, "the other writer's end stands")
	require.Equal(t, model.RunStateRunning, read.State, "the verdict wrote nothing")
}

// An assign of a run whose id already has an assignment writes none over it: a new assignment is
// written only while none of its id exists (B83).
func TestAnAssignOverAnExistingAssignmentWritesNothing(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := queuedOf(t, repositories)
	other := uuid.New()
	_, err := pool.Exec(t.Context(), `INSERT INTO assignments (id, run_id, kind, agent_id, agent_session, fence, state, assigned_at, ended_at)
		VALUES ($1, $1, 'command', $2, $3, 1, 'given_up', now(), now())`, run.ID, agent, other)
	require.NoError(t, err)

	_, err = repositories.Runs.Move(t.Context(), run.ID, "assign", func(current model.Run) (model.Run, error) {
		return current.Assigned(model.Take{Agent: agent, Session: uuid.New(), Taken: time.Now()})
	})

	require.ErrorIs(t, err, model.ErrConflict)
	var session uuid.UUID
	var state string
	require.NoError(t, pool.QueryRow(t.Context(), "SELECT agent_session, state FROM assignments WHERE id = $1", run.ID).Scan(&session, &state))
	require.Equal(t, other, session, "the row as it was")
	require.Equal(t, "given_up", state)
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, read.State)
}

// The agents' runs that ended carry their assignments, whose fence the copy of a log recovered
// at a start ends under (B89).
func TestTheEndedAgentRunsCarryTheirAssignments(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	session := uuid.New()
	run := assigned(t, repositories, agentKey(t, repositories), session)
	_, err := finished(t, repositories, run, 1)
	require.NoError(t, err)

	ended, err := repositories.Runs.EndedOnAgentsSince(t.Context(), time.Now().Add(-time.Minute), 10)

	require.NoError(t, err)
	require.Len(t, ended, 1)
	require.Equal(t, int64(1), ended[0].Fence())
	require.True(t, ended[0].TakenBy(session))
}

// A move that raises the fence and loses its write to another raise is decided again on the
// record that won: raising it once more is no repeat of the move that won, so it is
// model.ErrConflict, never the other move's run answered as this one's (B83, retryLostMove).
func TestAFenceRaiseThatLostToAnotherIsAConflict(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := assigned(t, repositories, agent, uuid.New())
	digest := "sha256:" + strings.Repeat("a", 64)
	raise := func(current model.Run) (model.Run, error) { return current.ImageMoved(agent, current.Fence(), digest) }
	calls := 0
	_, err := repositories.Runs.Move(t.Context(), run.ID, "imageMoved", func(current model.Run) (model.Run, error) {
		calls++
		if calls == 1 { // another raise commits between this move's read and its write
			_, err := repositories.Runs.Move(context.WithoutCancel(t.Context()), run.ID, "imageMoved", raise)
			require.NoError(t, err)
		}
		return raise(current)
	})
	require.ErrorIs(t, err, model.ErrConflict)
	require.Equal(t, 2, calls, "decided again on the record that won")
	latest, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, int64(2), latest.Fence(), "the other raise, once")
}

// A run has one build, and each attempt of a unit one assignment (B123): a second row of either
// is refused.
func TestARunHasOneBuildAndOneAssignmentPerUnitAttempt(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := queuedOf(t, repositories)
	insert := func(kind string, unit any, attempt any) error {
		_, err := pool.Exec(t.Context(), `INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at)
			VALUES (gen_random_uuid(), $1, $2, $3, $4, $5, gen_random_uuid(), 1, 'assigned', now())`, run.ID, kind, unit, attempt, agent)
		return err
	}
	require.NoError(t, insert("build", nil, nil))
	require.NoError(t, insert("unit", "example.com/shop/cart", 1))
	require.NoError(t, insert("unit", "example.com/shop/cart", 2), "the unit's next attempt")
	require.NoError(t, insert("unit", "example.com/shop/pay", 1), "another unit")

	require.ErrorContains(t, insert("build", nil, nil), "assignments_one_per_attempt", "a second build")
	require.ErrorContains(t, insert("unit", "example.com/shop/cart", 1), "assignments_one_per_attempt", "an attempt again")
}

// unitAssigned is a run running on agent with one unit's assignment held at fence 1, as a units
// run's dispatch writes it (B123).
func unitAssigned(t *testing.T, repositories *testapplication.Repositories, pool interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
}, agent uuid.UUID,
) (run *model.Run, unit uuid.UUID) {
	t.Helper()
	run = queuedOf(t, repositories)
	unit = uuid.New()
	_, err := pool.Exec(t.Context(), `
		WITH running AS (UPDATE runs SET state = 'running', started_at = now(), agent_id = $2 WHERE id = $1 RETURNING id)
		INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at)
		SELECT $3, id, 'unit', 'example.com/shop/cart', 1, $2, gen_random_uuid(), 1, 'assigned', now() FROM running`, run.ID, agent, unit)
	require.NoError(t, err)
	return run, unit
}

// A unit's verdict ends its assignment alone: the run runs on, its verdict its planning's (B123);
// decided sees the ended assignment in the same transaction.
func TestAUnitsVerdictEndsItsAssignmentAlone(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run, unit := unitAssigned(t, repositories, pool, agent)
	var seen model.Assignment
	exit := 1

	ended, err := repositories.Runs.MoveAssignment(t.Context(), unit, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: agent, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictRed, ExitCode: &exit}, LogBytes: 3})
	}, func(_ context.Context, ended model.Assignment) error {
		seen = ended
		return nil
	})

	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateFinished, ended.State)
	require.Equal(t, "example.com/shop/cart", ended.Unit)
	require.Equal(t, 1, ended.Attempt)
	require.Equal(t, *ended, seen, "decided sees what was written")
	read, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateRunning, read.State, "the run runs on")
}

// What decided refuses rolls the assignment's end back; a verdict of another fence is refused.
func TestAnAssignmentsEndThatDecidedRefusesIsNotWritten(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)
	finish := func(fence int64) func(model.Assignment) (model.Assignment, error) {
		return func(current model.Assignment) (model.Assignment, error) {
			return current.FinishedOn(model.AgentVerdict{Agent: agent, Fence: fence, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}})
		}
	}

	_, err := repositories.Runs.MoveAssignment(t.Context(), unit, "finishAssignment", finish(1), func(context.Context, model.Assignment) error {
		return errors.New("planning failed")
	})
	require.ErrorContains(t, err, "planning failed")
	_, err = repositories.Runs.MoveAssignment(t.Context(), unit, "finishAssignment", finish(2), nil)
	require.ErrorIs(t, err, model.ErrConflict)

	read, err := repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateAssigned, read.State, "nothing written")
	held, err := repositories.Runs.HeldUnitAssignments(t.Context())
	require.NoError(t, err)
	require.Len(t, held, 1)
	require.Equal(t, unit, held[0].ID)
}

// The reads of the held units fail past their bounds, 1 000 of one agent and 10 000 of all, rather
// than leave an assignment unknown (B83, B86).
func TestTheHeldUnitReadsFailPastTheirBounds(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	run := queuedOf(t, repositories)
	hold := func(holder uuid.UUID, first, last int) {
		_, err := pool.Exec(t.Context(), `INSERT INTO assignments (id, run_id, kind, unit, attempt, agent_id, agent_session, fence, state, assigned_at)
			SELECT gen_random_uuid(), $1, 'unit', 'example.com/shop/u' || n, 1, $2, gen_random_uuid(), 1, 'assigned', now()
			FROM generate_series($3::int, $4::int) n`, run.ID, holder, first, last)
		require.NoError(t, err)
	}
	hold(agent, 1, 1000)
	held, err := repositories.Runs.HeldUnitAssignmentsOfAgent(t.Context(), agent)
	require.NoError(t, err)
	require.Len(t, held, 1000)

	hold(agent, 1001, 1001)
	_, err = repositories.Runs.HeldUnitAssignmentsOfAgent(t.Context(), agent)
	require.ErrorContains(t, err, "more than 1000")

	hold(agentKey(t, repositories), 1002, 10000)
	held, err = repositories.Runs.HeldUnitAssignments(t.Context())
	require.NoError(t, err)
	require.Len(t, held, 10000)

	hold(agent, 10001, 10001)
	_, err = repositories.Runs.HeldUnitAssignments(t.Context())
	require.ErrorContains(t, err, "more than 10000")
}
