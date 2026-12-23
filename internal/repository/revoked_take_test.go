package repository_test

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testapplication"
)

// A revocation that commits after a take was decided and before it is written refuses the take
// (B82): a run's first assignment and a unit's alike, and the run stays queued.
func TestNoAssignmentIsWrittenForARevokedAgent(t *testing.T) {
	t.Parallel()
	repositories, _ := testapplication.NewRepositories(t, postgres)
	agent := agentKey(t, repositories)
	admin := asAdmin(t, repositories.Keys)
	run := queuedOf(t, repositories)

	_, err := repositories.Runs.Move(t.Context(), run.ID, "assign", func(current model.Run) (model.Run, error) {
		_, err := repositories.Keys.Revoke(context.WithoutCancel(admin), agent, func(model.APIKey, int) error { return nil })
		require.NoError(t, err)
		return current.Assigned(model.Take{Agent: agent, Session: uuid.New(), Taken: time.Now()})
	})
	require.ErrorIs(t, err, model.ErrKeyRevoked)
	stored, err := repositories.Runs.ByID(t.Context(), run.ID)
	require.NoError(t, err)
	require.Equal(t, model.RunStateQueued, stored.State)
	require.Nil(t, stored.AgentID)

	// a unit's assignment is written only for a running run (B143)
	running := queuedOf(t, repositories)
	_, err = repositories.Runs.Move(t.Context(), running.ID, "assign", func(current model.Run) (model.Run, error) {
		return current.Assigned(model.Take{Agent: agentKey(t, repositories), Session: uuid.New(), Taken: time.Now()})
	})
	require.NoError(t, err)

	_, err = repositories.Runs.CreateAssignment(t.Context(), model.Assignment{
		ID: uuid.New(), Run: running.ID, Kind: model.AssignmentKindUnit, Agent: agent, Session: uuid.New(), Fence: 1, State: model.AssignmentStateAssigned,
	})
	require.ErrorIs(t, err, model.ErrKeyRevoked)
}
