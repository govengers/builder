package service

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A unit handed out anew gets an assignment of its own; one waiting again has the one it keeps
// taken again, not a second written (B143).
func TestTheDispatchTakesAKeptAssignmentAgain(t *testing.T) {
	var created, taken []model.Assignment
	record := func(into *[]model.Assignment) func(context.Context, model.Assignment) (*model.Assignment, error) {
		return func(_ context.Context, assignment model.Assignment) (*model.Assignment, error) {
			*into = append(*into, assignment)
			return &assignment, nil
		}
	}
	dispatch := &AgentDispatch{logs: newLogs(t), copies: map[uuid.UUID]*runCopy{}, createAssignment: record(&created), takeAgain: record(&taken)}
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), session: uuid.New()}
	kept := uuid.New()

	first, err := dispatch.createUnit(t.Context(), agent, NewAssignment{Run: uuid.New(), Unit: "a", Attempt: 1})
	require.NoError(t, err)
	again, err := dispatch.createUnit(t.Context(), agent, NewAssignment{Retake: kept, Run: uuid.New(), Unit: "a", Attempt: 1})
	require.NoError(t, err)

	require.Len(t, created, 1)
	require.NotEqual(t, uuid.Nil, first.ID)
	require.Len(t, taken, 1)
	require.Equal(t, kept, again.ID)
	require.Equal(t, agent.key, again.Agent)
}
