package service_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
	"github.com/govengers/builder/internal/testapplication"
)

// retake takes the run's unit example.com/shop/u1 back from the agent that holds assignment id and gives it
// out again under the next fence, as a lost agent and the planning do (B143); waits runs while
// the unit waits.
func retake(t *testing.T, application *testapplication.Application, run uuid.UUID, id uuid.UUID, waits func()) {
	t.Helper()
	const name = "example.com/shop/u1"
	runs, err := repository.NewRunRepository(&repository.RunRepositoryOptions{Pool: application.Pool, Auditor: application.Audit})
	require.NoError(t, err)
	units, err := repository.NewRunUnitRepository(&repository.RunUnitRepositoryOptions{Pool: application.Pool})
	require.NoError(t, err)
	held, err := runs.AssignmentByID(t.Context(), id)
	require.NoError(t, err)
	_, err = application.Runs.GiveUpAssignmentOnAgent(t.Context(), id, model.GiveUp{Agent: held.Agent, Fence: held.Fence, Summary: model.SummaryLostAgent},
		func(ctx context.Context, _ model.Assignment) error {
			_, err := units.Move(ctx, run, name, 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.AgentLost(id) })
			return err
		})
	require.NoError(t, err)
	application.Execution.Dispatcher.UnitEnded(id, held.Agent, held.Fence)
	if waits != nil {
		waits()
	}
	var next *model.Assignment
	err = runs.InOneTransaction(t.Context(), "assignUnits", func(ctx context.Context) error {
		var err error
		next, err = application.Runs.TakeAssignmentAgain(ctx, model.Assignment{ID: id, Agent: held.Agent, Session: held.Session, Payload: held.Payload})
		if err != nil {
			return err
		}
		_, err = units.Move(ctx, run, name, 1, func(unit model.RunUnit) (model.RunUnit, error) { return unit.Assigned(id) })
		return err
	})
	require.NoError(t, err)
	application.Execution.Dispatcher.TakeUnit(*next)
}
