package service

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// A unit of a project the connection does not take is not sent, and is that connection's as if it
// were: no later look at the dispatch delivers or gives it up for it again (B158).
func TestADeliveryRefusedForItsProjectIsCountedForTheAgent(t *testing.T) {
	t.Parallel()
	agent := &dispatchedAgent{key: uuid.New(), session: uuid.New(), delivered: deliveries{}, scope: model.NewAgentScope(nil, model.AgentProjects{"other"})}
	another := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), session: agent.session, delivered: deliveries{}}
	assignment := model.Assignment{ID: uuid.New(), Agent: agent.key, Session: agent.session, Fence: 1}
	dispatch := &AgentDispatch{
		agents:  map[uuid.UUID]*dispatchedAgent{agent.key: agent},
		running: map[uuid.UUID]dispatched{assignment.ID: {agent: agent.key, fence: 1}},
	}
	require.True(t, agent.lacks(assignment))

	_, sent, err := dispatch.deliverUnit(agent, model.Run{Project: "builder"}, assignment)

	require.NoError(t, err)
	require.False(t, sent)
	require.False(t, agent.lacks(assignment))
	require.True(t, another.lacks(assignment), "the count is the agent's")
}
