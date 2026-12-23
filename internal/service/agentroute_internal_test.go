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
func (r routing) connect(first byte, free int) *dispatchedAgent {
	agent := &dispatchedAgent{key: uuid.UUID{first}, runs: free, free: free}
	r.agents[agent.key] = agent
	return agent
}

func (r routing) reports(agent *dispatchedAgent, digests map[string]string) {
	r.hub.pool.report(agent.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: r.project, Digests: digests}}})
}

func (r routing) run() waitingRun {
	return waitingRun{run: uuid.New(), project: r.project, image: routedImage, offered: time.Now()}
}

// The run goes to the free agent with the most slots among those that report its image, equal
// ones by key; an agent without the image never takes it while one reports it, busy or not.
func TestTheRouteGoesByImageThenFreeSlotsThenKey(t *testing.T) {
	t.Parallel()
	r := newRouting(time.Hour)
	held := map[string]string{routedImage: "sha256:a"}
	without := r.connect(1, 9)
	second := r.connect(3, 2)
	first := r.connect(2, 2)
	r.reports(without, map[string]string{})
	r.reports(second, held)
	r.reports(first, held)

	for range 20 { // the agents' map has no order of its own
		agent, _ := r.route(r.run())
		require.Same(t, first, agent, "equal slots: the lower key")
	}
	second.free = 3
	agent, _ := r.route(r.run())
	require.Same(t, second, agent, "more slots")

	first.free, second.free = 0, 0
	run := r.run()
	run.offered = time.Now().Add(-2 * time.Hour)
	agent, until := r.route(run)
	require.Nil(t, agent, "its agents are busy, however long it waited")
	require.True(t, until.IsZero())

	second.free = 1
	r.forgetting[second.key] = &forgottenHello{}
	agent, until = r.route(run)
	require.Nil(t, agent, "a forgotten session takes nothing, and still has the image")
	require.True(t, until.IsZero())
}

// While no connected agent reports the image, the run waits for one from the later of its offer
// and the last agent's leave; then any free agent takes it.
func TestARunWithoutAReportingAgentWaitsBounded(t *testing.T) {
	t.Parallel()
	r := newRouting(time.Hour)
	free := r.connect(1, 1)
	run := r.run()

	agent, until := r.route(run)
	require.Nil(t, agent)
	require.Equal(t, run.offered.Add(time.Hour), until)

	run.offered = time.Now().Add(-2 * time.Hour)
	agent, _ = r.route(run)
	require.Same(t, free, agent, "the wait is over")

	r.agentLeft = time.Now()
	agent, until = r.route(run)
	require.Nil(t, agent, "the agent that had it may be reconnecting")
	require.Equal(t, r.agentLeft.Add(time.Hour), until)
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
