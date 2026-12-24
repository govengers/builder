package repository_test

import (
	"context"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// finishUnit is a unit's verdict of agent under fence 1.
func finishUnit(agent uuid.UUID) func(model.Assignment) (model.Assignment, error) {
	return func(current model.Assignment) (model.Assignment, error) {
		return current.FinishedOn(model.AgentVerdict{Agent: agent, Fence: 1, Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}})
	}
}

// A move that read the assignment before another move ended it loses its guard: model.ErrConflict,
// nothing written, and its decision is never taken (B83: a verdict and a give-up end it once).
func TestAMoveThatLostItsGuardDecidesNothing(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)
	decisions := 0
	decided := func(context.Context, model.Assignment) error { decisions++; return nil }

	// Other moves wait for the run's row (B143), so only one of the same transaction can come
	// between this move's read and its write.
	require.NoError(t, repositories.Runs.InOneTransaction(t.Context(), "twoMoves", func(ctx context.Context) error {
		_, err := repositories.Runs.MoveAssignment(ctx, unit, "finishAssignment", func(current model.Assignment) (model.Assignment, error) {
			_, err := repositories.Runs.MoveAssignment(ctx, unit, "giveUpAssignment", func(current model.Assignment) (model.Assignment, error) {
				return current.GivenUpOn(model.GiveUp{Agent: agent, Fence: 1, Summary: model.SummaryLostAgent})
			}, decided)
			require.NoError(t, err)
			return finishUnit(agent)(current)
		}, decided)
		require.ErrorIs(t, err, model.ErrConflict)
		return nil
	}))

	require.Equal(t, 1, decisions, "the give-up's alone")
	read, err := repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateGivenUp, read.State)
}

// A decision's error rolls the end back as a model.DecisionError, which matches none of the
// model's conditions whatever its cause: the caller never reads it as its own guard's loss.
func TestADecisionsConflictIsNoConflictOfTheMove(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)

	for _, cause := range []error{model.ErrConflict, model.ErrNotFound, model.ErrInvalid} {
		_, err := repositories.Runs.MoveAssignment(t.Context(), unit, "finishAssignment", finishUnit(agent), func(context.Context, model.Assignment) error {
			return cause
		})
		var decision *model.DecisionError
		require.ErrorAs(t, err, &decision)
		require.Equal(t, cause, decision.Cause)
		for _, condition := range []error{model.ErrConflict, model.ErrNotFound, model.ErrInvalid} {
			require.NotErrorIs(t, err, condition)
		}
	}
	read, err := repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateAssigned, read.State, "rolled back")
}

// The held unit assignments are the builds' and units' still assigned: never an ended one, never a
// command's; one agent's are its own alone (B83, B85, B86).
func TestTheHeldUnitAssignmentsAreTheAssignedOnesOfTheirAgent(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent, other := agentKey(t, repositories), agentKey(t, repositories)
	_, held := unitAssigned(t, repositories, pool, agent)
	_, ended := unitAssigned(t, repositories, pool, agent)
	_, others := unitAssigned(t, repositories, pool, other)
	_, err := repositories.Runs.MoveAssignment(t.Context(), ended, "finishAssignment", finishUnit(agent), nil)
	require.NoError(t, err)
	command := assigned(t, repositories, agent, uuid.New()) // an M3 run's, held

	all, err := repositories.Runs.HeldUnitAssignments(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []uuid.UUID{held, others}, idsOf(all))
	ofAgent, err := repositories.Runs.HeldUnitAssignmentsOfAgent(t.Context(), agent)
	require.NoError(t, err)
	require.Equal(t, []uuid.UUID{held}, idsOf(ofAgent))
	require.NotContains(t, idsOf(ofAgent), command.ID)
}

func idsOf(assignments []model.Assignment) []uuid.UUID {
	ids := make([]uuid.UUID, 0, len(assignments))
	for _, assignment := range assignments {
		ids = append(ids, assignment.ID)
	}
	return ids
}

// An assignment's sandbox is written once, by the agent and fence that hold or held it (B90); a new
// fence of the same id starts without one.
func TestAnAssignmentsSandboxIsItsAgentsAndFencesOnce(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent, other := agentKey(t, repositories), agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)

	for name, attempt := range map[string]struct {
		agent uuid.UUID
		fence int64
	}{"another agent": {other, 1}, "another fence": {agent, 2}} {
		written, err := repositories.Runs.RecordSandbox(t.Context(), unit, attempt.agent, attempt.fence, "sandbox-x")
		require.NoError(t, err)
		require.False(t, written, name)
	}
	written, err := repositories.Runs.RecordSandbox(t.Context(), unit, agent, 1, "sandbox-1")
	require.NoError(t, err)
	require.True(t, written)
	written, err = repositories.Runs.RecordSandbox(t.Context(), unit, agent, 1, "sandbox-2")
	require.NoError(t, err)
	require.False(t, written, "once")
	read, err := repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Equal(t, "sandbox-1", read.SandboxID)

	_, err = repositories.Runs.MoveAssignment(t.Context(), unit, "reassign", func(current model.Assignment) (model.Assignment, error) {
		next := current
		next.Fence++
		return next, nil
	}, nil)
	require.NoError(t, err)
	read, err = repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Empty(t, read.SandboxID, "the new fence's sandbox is its own released's")
	written, err = repositories.Runs.RecordSandbox(t.Context(), unit, agent, 2, "sandbox-3")
	require.NoError(t, err)
	require.True(t, written)
}

// An assignment's sandbox kind is `ready` or `cold` (B91): the record refuses another.
func TestAnAssignmentsSandboxKindIsReadyOrCold(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)

	_, err := pool.Exec(t.Context(), "UPDATE assignments SET sandbox_kind = 'warm' WHERE id = $1", unit)
	var refused *pgconn.PgError
	require.ErrorAs(t, err, &refused)
	require.Equal(t, "23514", refused.Code)
	_, err = pool.Exec(t.Context(), "UPDATE assignments SET sandbox_kind = 'cold' WHERE id = $1", unit)
	require.NoError(t, err)
}

// The verdict of an agent whose key does not allow the run's project is not written, neither a
// run's nor a build's or unit's, nor is its `stale`, nor of a revoked key; a key that allows it
// writes it (B82, B175).
func TestAVerdictOfAProjectTheAgentsKeyExcludesIsNotWritten(t *testing.T) {
	t.Parallel()
	repositories, pool := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	_, unit := unitAssigned(t, repositories, pool, agent)
	command := assigned(t, repositories, agent, uuid.New())
	bind := func(projects string) {
		t.Helper()
		_, err := pool.Exec(t.Context(), "UPDATE api_keys SET projects = "+projects+" WHERE id = $1", agent)
		require.NoError(t, err)
	}
	finish := func() (unitErr, commandErr error) {
		_, unitErr = repositories.Runs.FinishAssignment(t.Context(), unit, agent, finishUnit(agent), nil)
		_, commandErr = repositories.Runs.MoveForAgent(t.Context(), command.ID, agent, "finishRun", func(current model.Run) (model.Run, error) {
			return current.FinishedOn(model.AgentVerdict{Agent: agent, Fence: current.Fence(), Outcome: model.Outcome{Verdict: model.VerdictGreen, ExitCode: new(0)}})
		})
		return unitErr, commandErr
	}

	bind("'{another}'")
	unitErr, commandErr := finish()

	require.ErrorIs(t, unitErr, model.ErrKeyExcludes)
	require.ErrorIs(t, commandErr, model.ErrKeyExcludes)
	held, err := repositories.Runs.AssignmentByID(t.Context(), unit)
	require.NoError(t, err)
	require.Equal(t, model.AssignmentStateAssigned, held.State)

	_, err = repositories.Runs.MoveForAgent(t.Context(), command.ID, agent, "imageMoved", func(current model.Run) (model.Run, error) {
		return current.ImageMoved(agent, current.Fence(), "sha256:"+strings.Repeat("0", 64))
	})
	require.ErrorIs(t, err, model.ErrKeyExcludes, "a stale writes no more than a verdict")
	for assignment, known := range map[uuid.UUID]bool{unit: true, command.ID: true, uuid.New(): false} {
		allowed, found, err := repositories.Keys.AllowsAssignment(t.Context(), agent, assignment)
		require.NoError(t, err)
		require.False(t, allowed)
		require.Equal(t, known, found)
	}

	bind("ARRAY(SELECT name FROM projects)")
	_, err = pool.Exec(t.Context(), "UPDATE api_keys SET revoked_at = now(), revoked_by = id WHERE id = $1", agent)
	require.NoError(t, err)
	unitErr, commandErr = finish()
	require.ErrorIs(t, unitErr, model.ErrKeyExcludes, "a revoked key")
	require.ErrorIs(t, commandErr, model.ErrKeyExcludes, "a revoked key")
	_, err = pool.Exec(t.Context(), "UPDATE api_keys SET revoked_at = NULL, revoked_by = NULL WHERE id = $1", agent)
	require.NoError(t, err)
	unitErr, commandErr = finish()

	require.NoError(t, unitErr)
	require.NoError(t, commandErr)
}
