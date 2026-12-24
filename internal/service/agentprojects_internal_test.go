package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// An agent restricted to another project is never chosen: not for its free slots, not for an image
// it holds, not for its affinity, and not once the wait for the image ended.
func TestTheRouteNeverGoesToAnAgentThatDoesNotTakeTheProject(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	held := map[string]string{routedImage: "sha256:a"}
	restricted := routes.connect(1, 9)
	restricted.scope = only("own")
	open := routes.connect(2, 1)
	routes.reports(restricted, held)

	run := routes.run()
	run.projectName = "other"
	run.affinity = affinityKey{recipe: "check"}
	routes.warm = newAffinityMemory(affinityKeys)
	routes.warm.note(run.affinity, restricted.key)
	agent, until := routes.pick(run)
	require.Nil(t, agent, "the restricted agent's image does not count: the run waits for a holder")
	require.False(t, until.IsZero())

	run.offered = time.Now().Add(-2 * time.Hour)
	agent, _ = routes.pick(run)
	require.Same(t, open, agent)

	open.free = 0
	agent, until = routes.pick(run)
	require.Nil(t, agent, "busy open agent: still never the restricted one")
	require.True(t, until.IsZero())

	delete(routes.agents, open.key)
	agent, until = routes.pick(run)
	require.Nil(t, agent, "no connected agent takes the project: the run stays queued")
	require.True(t, until.IsZero())

	run.projectName = "own"
	agent, _ = routes.pick(run)
	require.Same(t, restricted, agent)
}

// Equal free slots go to the restricted agent, whatever the keys say: the open one's stays for the
// projects only it takes. More free slots still win.
func TestARestrictedAgentIsPreferredAtEqualFreeSlots(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	open := routes.connect(1, 1)
	restricted := routes.connect(2, 1)
	restricted.scope = only("own")
	run := routes.run()
	run.projectName = "own"
	run.offered = time.Now().Add(-2 * time.Hour)

	for range 20 { // the agents are a map: every order
		agent, _ := routes.pick(run)
		require.Same(t, restricted, agent)
	}

	open.free = 2
	agent, _ := routes.pick(run)
	require.Same(t, open, agent)
}

func TestAnAgentsTargetsAreThoseOfItsProjects(t *testing.T) {
	t.Parallel()
	targets := []protocol.PoolTarget{{ProjectName: "own", Image: "a"}, {ProjectName: "other", Image: "b"}}

	require.Equal(t, targets, targetsFor(model.NewAgentScope(nil, nil), targets), "an agent without the setting takes every project")
	require.Equal(t, targets[:1], targetsFor(only("own"), targets))
	require.Empty(t, targetsFor(only("later"), targets))
	require.Len(t, targets, 2, "the pool's own list stays whole")
}

// Neither send point hands a restricted connection another project's work, whatever led there.
func TestNoAssignIsSentForAnotherProject(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	agent := routes.connect(1, 2)
	agent.scope = only("own")
	agent.delivered, agent.session = deliveries{}, uuid.New()
	run := model.Run{ID: uuid.New(), Project: "other"}

	routes.mutex.Lock()
	require.Zero(t, routes.sendAssign(agent, run)) // it releases the mutex
	assignment := model.Assignment{ID: uuid.New(), Agent: agent.key, Session: agent.session, Fence: 1}
	routes.running = map[uuid.UUID]dispatched{assignment.ID: {agent: agent.key, fence: 1}}
	routes.mutex.Lock()
	_, sent, err := routes.deliverUnit(agent, run, assignment)
	routes.mutex.Unlock()

	require.NoError(t, err)
	require.False(t, sent)
	require.Zero(t, agent.seq, "nothing numbered, nothing sent")
	require.True(t, agent.delivered.has(assignment.ID, 1), "not tried again")
}

// only is the scope of an agent that names the projects, its key bound to none.
func only(projects ...string) model.AgentScope { return model.NewAgentScope(nil, projects) }
