package service

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A held unit whose run the dispatch does not know is never delivered: where the key is bound the
// run is read from the record, and one that cannot be read leaves the hello unanswered, with
// nothing given up on a guess (B175).
func TestAHeldUnitOfARunTheDispatchDoesNotKnow(t *testing.T) {
	t.Parallel()
	for name, tried := range map[string]struct {
		project string
		unread  error
		givenUp bool
	}{
		"of a project the key excludes": {project: "other", givenUp: true},
		"of a project the key allows":   {project: "builder"},
		"whose run cannot be read":      {unread: errors.New("the database is away")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, givenUp := servingDispatch(t, &recordingConnection{})
			unit := heldUnitOf(agent, uuid.New())
			dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, nil }
			dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return []model.Assignment{unit}, nil }
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
				return &model.Run{ID: unit.Run, Project: tried.project, State: model.RunStateRunning}, tried.unread
			}

			welcome, err := dispatch.Connected(t.Context(), agent.key, 2, model.AgentConnection{
				Session: agent.session, Scope: model.NewAgentScope(model.KeyProjects{"builder"}, nil),
			}, &recordingConnection{})

			require.Empty(t, welcome.Assignments)
			if tried.unread != nil {
				require.ErrorIs(t, err, errNotConfirmed)
				require.Empty(t, givenUp)
				return
			}
			require.NoError(t, err)
			if tried.givenUp {
				require.Equal(t, model.SummaryForeignProject("other"), <-givenUp)
				return
			}
			require.Empty(t, givenUp)
		})
	}
}
