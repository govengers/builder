package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
)

const routedImage = "example.com/sandbox:1"

// routing is a dispatch with a hub that holds the pool alone, and its connected agents.
type routing struct {
	*AgentDispatch
	project uuid.UUID
}

func newRouting(wait time.Duration) routing {
	return routing{
		AgentDispatch: &AgentDispatch{
			hub: &AgentHub{pool: newAgentPool(nil)}, imageWait: wait,
			agents: map[uuid.UUID]*dispatchedAgent{}, forgetting: map[uuid.UUID]*forgottenHello{},
		},
		project: uuid.New(),
	}
}

// connect adds an agent of the key that starts with first and has free slots.
func (routes routing) connect(first byte, free int) *dispatchedAgent {
	agent := &dispatchedAgent{key: uuid.UUID{first}, runs: free, free: free}
	routes.agents[agent.key] = agent
	return agent
}

func (routes routing) reports(agent *dispatchedAgent, digests map[string]string) {
	routes.hub.pool.report(agent.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: routes.project, Digests: digests}}})
}

func (routes routing) run() waitingRun {
	return waitingRun{run: uuid.New(), project: routes.project, image: routedImage, offered: time.Now()}
}

// The run goes to the free agent with the most slots among those that report its image, equal
// ones by key; an agent without the image never takes it while one reports it, busy or not.
func TestTheRouteGoesByImageThenFreeSlotsThenKey(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	held := map[string]string{routedImage: "sha256:a"}
	without := routes.connect(1, 9)
	second := routes.connect(3, 2)
	first := routes.connect(2, 2)
	routes.reports(without, map[string]string{})
	routes.reports(second, held)
	routes.reports(first, held)

	for range 20 { // the agents' map has no order of its own
		agent, _ := routes.route(routes.run())
		require.Same(t, first, agent, "equal slots: the lower key")
	}
	second.free = 3
	agent, _ := routes.route(routes.run())
	require.Same(t, second, agent, "more slots")

	first.free, second.free = 0, 0
	run := routes.run()
	run.offered = time.Now().Add(-2 * time.Hour)
	agent, until := routes.route(run)
	require.Nil(t, agent, "its agents are busy, however long it waited")
	require.True(t, until.IsZero())

	second.free = 1
	routes.forgetting[second.key] = &forgottenHello{}
	agent, until = routes.route(run)
	require.Nil(t, agent, "a forgotten session takes nothing, and still has the image")
	require.True(t, until.IsZero())
}

// While no connected agent reports the image, the run waits for one from the later of its offer
// and the last agent's leave; then any free agent takes it.
func TestARunWithoutAReportingAgentWaitsBounded(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	free := routes.connect(1, 1)
	run := routes.run()

	agent, until := routes.route(run)
	require.Nil(t, agent)
	require.Equal(t, run.offered.Add(time.Hour), until)

	run.offered = time.Now().Add(-2 * time.Hour)
	agent, _ = routes.route(run)
	require.Same(t, free, agent, "the wait is over")

	routes.agentLeft = time.Now()
	agent, until = routes.route(run)
	require.Nil(t, agent, "the agent that had it may be reconnecting")
	require.Equal(t, routes.agentLeft.Add(time.Hour), until)
}

// A digest of a reference that is no target any more stays while the connection lasts; one of the
// target that a newer report does not name goes, and everything goes with the connection.
func TestThePoolKeepsTheDigestsOfFormerTargets(t *testing.T) {
	t.Parallel()
	pool := newAgentPool(nil)
	agent, project := uuid.New(), uuid.New()
	report := func(digests map[string]string) {
		pool.report(agent, protocol.Pool{Projects: []protocol.PoolProject{{Project: project, Digests: digests}}})
	}
	pool.targets = []protocol.PoolTarget{{Project: project, Image: "old"}}
	report(map[string]string{"old": "sha256:a"})
	pool.targets = []protocol.PoolTarget{{Project: project, Image: "new"}}
	report(map[string]string{"new": "sha256:b"})
	require.Equal(t, "sha256:a", pool.Digest(agent, project, "old"))
	require.Equal(t, "sha256:b", pool.Digest(agent, project, "new"))

	report(map[string]string{})
	require.Empty(t, pool.Digest(agent, project, "new"), "the target's image went")
	require.Equal(t, "sha256:a", pool.Digest(agent, project, "old"))

	pool.report(agent, protocol.Pool{})
	require.Equal(t, "sha256:a", pool.Digest(agent, project, "old"), "a report that names no project")

	pool.forget(agent)
	require.Empty(t, pool.Digest(agent, project, "old"))
}
