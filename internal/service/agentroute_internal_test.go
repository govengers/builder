package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

const routedImage = "example.com/sandbox:1"

// routing is a dispatch with a hub that holds the pool alone, and its connected agents.
type routing struct {
	*AgentDispatch
	project uuid.UUID
}

// pick routes the run by the pool as it is now.
func (routes routing) pick(run waitingRun) (*dispatchedAgent, time.Time) {
	return routes.route(&run, routes.imageRoutes())
}

func newRouting(wait time.Duration) routing {
	return routing{
		AgentDispatch: &AgentDispatch{
			hub: &AgentHub{pool: newAgentPool(nil, wait)}, imageWait: wait,
			agents: map[uuid.UUID]*dispatchedAgent{}, forgetting: map[uuid.UUID]*forgottenHello{},
		},
		project: uuid.New(),
	}
}

// connect adds an agent of the key that starts with first and has free slots.
func (routes routing) connect(first byte, free int) *dispatchedAgent {
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.UUID{first}, runs: free, free: free}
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
		agent, _ := routes.pick(routes.run())
		require.Same(t, first, agent, "equal slots: the lower key")
	}
	second.free = 3
	agent, _ := routes.pick(routes.run())
	require.Same(t, second, agent, "more slots")

	first.free, second.free = 0, 0
	run := routes.run()
	run.offered = time.Now().Add(-2 * time.Hour)
	agent, until := routes.pick(run)
	require.Nil(t, agent, "its agents are busy, however long it waited")
	require.True(t, until.IsZero())

	second.free = 1
	routes.forgetting[second.key] = &forgottenHello{}
	agent, until = routes.pick(run)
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

	agent, until := routes.pick(run)
	require.Nil(t, agent)
	require.Equal(t, run.offered.Add(time.Hour), until)

	run.offered = time.Now().Add(-2 * time.Hour)
	agent, _ = routes.pick(run)
	require.Same(t, free, agent, "the wait is over")
}

// A connection's end prolongs the wait only of runs whose image it had reported, from the moment
// its report goes: an agent that comes and goes postpones no other run.
func TestOnlyTheImagesOfADepartedAgentAreWaitedForAnew(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	free := routes.connect(1, 1)
	holder, other := routes.connect(2, 0), routes.connect(3, 0)
	routes.reports(holder, map[string]string{routedImage: "sha256:a"})
	routes.reports(other, map[string]string{"example.com/other:1": "sha256:b"})
	run := routes.run()
	run.offered = time.Now().Add(-2 * time.Hour)

	routes.hub.pool.forget(other.key)
	delete(routes.agents, other.key)
	routes.hub.pool.forget(holder.key) // the report went, the dispatch has not heard of it yet
	before := time.Now()
	agent, until := routes.pick(run)
	require.Nil(t, agent, "it had the image a moment ago")
	require.False(t, until.After(before.Add(time.Hour)))

	unrelated := routes.run()
	unrelated.image, unrelated.offered = "example.com/third:1", run.offered
	agent, _ = routes.pick(unrelated)
	require.Same(t, free, agent, "no departed agent had reported its image")
}

// A run queued long behind its holder waits anew when the holder goes, however old it is; a holder
// that comes and goes starts that wait imageWaitLimit times and no more.
func TestTheLossOfAHolderStartsAWaitOnlySoOften(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	routes.connect(1, 1)
	run := routes.run()
	run.offered = time.Now().Add(-100 * time.Hour)
	image := projectImage{project: run.project, reference: run.image}
	first := time.Now()
	for loss := range imageWaitLimit + 1 {
		snapshot := routes.imageRoutes()
		departed := first.Add(time.Duration(loss) * time.Second)
		snapshot.departed = map[projectImage]time.Time{image: departed}
		agent, until := routes.route(&run, snapshot)
		require.Nil(t, agent, "loss %d", loss)
		counted := min(loss, imageWaitLimit-1)
		require.Equal(t, first.Add(time.Duration(counted)*time.Second+time.Hour), until, "loss %d", loss)
	}
}

// The runs of one walk are routed by one snapshot: a report that comes between two of them gives
// the younger one nothing the older one was not offered.
func TestAWalkReadsOneStateOfTheReports(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	holder := routes.connect(1, 1)
	snapshot := routes.imageRoutes()
	older, younger := routes.run(), routes.run()
	agent, _ := routes.route(&older, snapshot)
	require.Nil(t, agent)
	routes.reports(holder, map[string]string{routedImage: "sha256:a"})
	agent, _ = routes.route(&younger, snapshot)
	require.Nil(t, agent, "the next walk takes the older one first")
}

// A pool frame is published only while its connection is the current one.
func TestAPoolFrameOfAReplacedConnectionPublishesNothing(t *testing.T) {
	t.Parallel()
	key, project := uuid.New(), uuid.New()
	hub := &AgentHub{pool: newAgentPool(nil, time.Minute), current: map[uuid.UUID]*agentLink{key: {scope: model.NewAgentScope(nil, nil), generation: 2}}}
	frame := []byte(`{"type":"pool","generation":1,"projects":[{"project":"` + project.String() + `","digests":{"` + routedImage + `":"sha256:` + strings.Repeat("a", 64) + `"}}]}`)

	require.NoError(t, hub.receivePool(key, 1, frame))
	require.Empty(t, hub.pool.Digest(key, project, routedImage))
	require.Empty(t, hub.pool.routes().holds[key])

	require.NoError(t, hub.receivePool(key, 2, frame))
	require.Equal(t, "sha256:"+strings.Repeat("a", 64), hub.pool.Digest(key, project, routedImage))
}

// An agent holds what the newest report of its connection names a digest of, targets or not; an
// image a report or the connection's end takes away is noted as departed.
func TestThePoolHoldsWhatTheNewestReportNames(t *testing.T) {
	t.Parallel()
	pool := newAgentPool(nil, time.Minute)
	agent, project := uuid.New(), uuid.New()
	report := func(digests map[string]string) {
		pool.report(agent, protocol.Pool{Projects: []protocol.PoolProject{{Project: project, Digests: digests}}})
	}
	image := func(reference string) projectImage { return projectImage{project: project, reference: reference} }

	report(map[string]string{"old": "sha256:a", "new": "sha256:b", "unread": ""})
	require.Equal(t, map[projectImage]bool{image("old"): true, image("new"): true}, pool.routes().holds[agent])
	require.Empty(t, pool.routes().departed)

	report(map[string]string{"new": "sha256:c"})
	routes := pool.routes()
	require.Equal(t, map[projectImage]bool{image("new"): true}, routes.holds[agent])
	require.Contains(t, routes.departed, image("old"))
	require.NotContains(t, routes.departed, image("new"), "another digest of it is still held")

	pool.forget(agent)
	routes = pool.routes()
	require.Empty(t, routes.holds[agent])
	require.Contains(t, routes.departed, image("new"))
}

// Two runs of one walk are measured against one moment, so the younger never passes the older at
// the end of their wait.
func TestAWalkMeasuresItsWaitsAgainstOneMoment(t *testing.T) {
	t.Parallel()
	const wait = 50 * time.Millisecond
	routes := newRouting(wait)
	routes.connect(1, 1)
	run := routes.run()
	snapshot := routes.imageRoutes()
	time.Sleep(2 * wait) //nolint:forbidigo // the walk crosses the run's deadline
	agent, _ := routes.route(&run, snapshot)
	require.Nil(t, agent)
}

// A departure is forgotten once no routing waits after it, and an empty queue takes no snapshot of
// the pool.
func TestDeparturesExpireAndAnEmptyQueueReadsNoPool(t *testing.T) {
	t.Parallel()
	const kept = 50 * time.Millisecond
	routes := newRouting(kept)
	leave := func(first byte, reference string) {
		agent := routes.connect(first, 1)
		routes.reports(agent, map[string]string{reference: "sha256:a"})
		routes.hub.pool.forget(agent.key)
	}
	leave(1, "a")
	time.Sleep(2 * kept) //nolint:forbidigo // the first departure ages
	leave(2, "b")
	require.Len(t, routes.hub.pool.departed, 1)

	routes.ctx, routes.hub = t.Context(), &AgentHub{} // a snapshot of this one would panic
	require.NotPanics(t, routes.assign)
}

// An image a newer report of its holder does not name (the image went, or its lookup failed) is
// waited for anew, as after a departure.
func TestATargetAReportNoLongerNamesIsWaitedForAnew(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	routes.connect(1, 1)
	holder := routes.connect(2, 0)
	routes.reports(holder, map[string]string{routedImage: "sha256:a"})
	run := routes.run()
	run.offered = time.Now().Add(-2 * time.Hour)

	routes.reports(holder, map[string]string{})
	agent, until := routes.pick(run)
	require.Nil(t, agent)
	require.False(t, until.IsZero())
}

// Among the agents that could take a run, the one that last executed its key does, unless it has
// more than affinitySlack busy slots above the emptiest; it is never a reason to wait (B155).
func TestTheRouteGoesBackToTheAgentThatLastExecutedTheKey(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Hour)
	held := map[string]string{routedImage: "sha256:a"}
	empty := routes.connect(1, 8)
	warm := routes.connect(2, 8)
	routes.reports(empty, held)
	routes.reports(warm, held)
	run := routes.run()
	run.affinity = affinityKey{project: routes.project, recipe: "check"}
	routes.warm = newAffinityMemory(affinityKeys)
	routes.warm.note(run.affinity, warm.key)
	pick := func() *dispatchedAgent {
		agent, _ := routes.pick(run)
		return agent
	}

	warm.free = 6
	require.Same(t, warm, pick(), "2 busy slots above the emptiest")
	warm.free = 5
	require.Same(t, empty, pick(), "3 above")
	empty.free = 7
	require.Same(t, warm, pick(), "counted from the emptiest, not from nothing")

	warm.free = 0
	require.Same(t, empty, pick(), "no free slot: not waited for")
	warm.free, empty.free = 8, 8
	bare := routes.connect(3, 8)
	routes.warm.note(run.affinity, bare.key)
	require.Same(t, empty, pick(), "without the image")
	routes.warm.note(run.affinity, warm.key)

	empty.free, warm.free = 8, 7
	routes.warm = nil
	require.Same(t, empty, pick(), "switched off")
}

// Each part and each of its shards leaves caches of its own behind (B155).
func TestEveryPartAndShardHasAnAffinityKeyOfItsOwn(t *testing.T) {
	t.Parallel()
	run := model.Run{ProjectID: uuid.New(), Recipe: model.Recipe{Name: "check"}}
	keys := map[affinityKey]bool{affinityOf(run): true}
	for _, part := range []model.Run{
		{ProjectID: run.ProjectID, Recipe: run.Recipe, Part: "lint"},
		{ProjectID: run.ProjectID, Recipe: run.Recipe, Part: "unit", Shard: model.Shard{Index: 1, Total: 2}},
		{ProjectID: run.ProjectID, Recipe: run.Recipe, Part: "unit", Shard: model.Shard{Index: 2, Total: 2}},
	} {
		keys[affinityOf(part)] = true
	}
	require.Len(t, keys, 4)
}

// The memory holds the keys noted last and no more; switched off, it holds none (B155).
func TestTheAffinityMemoryIsBounded(t *testing.T) {
	t.Parallel()
	first, second, third := affinityKey{recipe: "first"}, affinityKey{recipe: "second"}, affinityKey{recipe: "third"}
	agent, other := uuid.New(), uuid.New()
	memory := newAffinityMemory(2)
	memory.note(first, agent)
	memory.note(second, agent)
	memory.note(first, other) // noted again: the second is now the oldest
	memory.note(third, agent)

	require.Equal(t, other, memory.last(first))
	require.Equal(t, uuid.Nil, memory.last(second), "forgotten")
	require.Equal(t, agent, memory.last(third))
	require.Len(t, memory.byKey, 2)
	require.Equal(t, 2, memory.recent.Len())

	var off *affinityMemory
	off.note(first, agent)
	require.Equal(t, uuid.Nil, off.last(first))
}

// While an agent brings a run's image the run waits until the pull's wait after its queueing,
// past the image wait; after the third failure and without a pull it waits the image wait alone,
// from the moment the image stopped coming (B145).
func TestARunWaitsOnWhileItsImageIsComing(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Minute)
	routes.pullWait = time.Hour
	puller := routes.connect(1, 1)
	says := func(pulls ...protocol.PoolPull) {
		routes.hub.pool.report(puller.key, protocol.Pool{Pulls: pulls})
	}
	route := func(queued, offered time.Duration) (*dispatchedAgent, time.Time, waitingRun) {
		run := routes.run()
		run.queuedAt, run.offered = time.Now().Add(-queued), time.Now().Add(-offered)
		agent, until := routes.route(&run, routes.imageRoutes())
		return agent, until, run
	}
	pullOf := func(state string, failures int) protocol.PoolPull {
		return protocol.PoolPull{Image: routedImage, State: state, Failures: failures}
	}

	for _, coming := range []protocol.PoolPull{pullOf(protocol.PullPulling, 0), pullOf(protocol.PullQueued, 0), pullOf(protocol.PullRetrying, 1), pullOf(protocol.PullRetrying, 2)} {
		says(coming)
		agent, until, run := route(10*time.Minute, 2*time.Minute)
		require.Nil(t, agent, coming)
		require.Equal(t, run.queuedAt.Add(time.Hour), until, "from its queueing, whenever offered")
	}
	agent, _, _ := route(2*time.Hour, 2*time.Minute)
	require.Equal(t, puller, agent, "the pull's wait is over")

	for name, stop := range map[string]func(){
		"the third failure":    func() { says(pullOf(protocol.PullRetrying, 3)) },
		"pulling after it":     func() { says(pullOf(protocol.PullPulling, 3)) },
		"a report without it":  func() { says() },
		"the agent's own loss": func() { routes.hub.pool.forget(puller.key) },
	} {
		says(pullOf(protocol.PullPulling, 0))
		before := time.Now()
		stop()
		agent, until, _ := route(10*time.Minute, 10*time.Minute)
		require.Nil(t, agent, name)
		require.WithinRange(t, until, before.Add(time.Minute), time.Now().Add(time.Minute), name)
	}
}

// A run that waited long behind busy agents gets the grace when its image's holder comes back
// without it and pulls, as it would without the pull.
func TestAComingImageIsNeverWaitedForShorter(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Minute)
	routes.pullWait = 10 * time.Minute
	holder := routes.connect(1, 1)
	run := routes.run()
	run.queuedAt, run.offered = time.Now().Add(-12*time.Minute), time.Now().Add(-12*time.Minute)
	routes.hub.pool.report(holder.key, protocol.Pool{Projects: []protocol.PoolProject{{Project: run.project, Digests: map[string]string{run.image: routedImage}}}})

	before := time.Now()
	routes.hub.pool.forget(holder.key) // it reconnects with an empty image store
	routes.hub.pool.report(holder.key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: run.image, State: protocol.PullPulling}}})
	agent, until := routes.route(&run, routes.imageRoutes())

	require.Nil(t, agent)
	require.WithinRange(t, until, before.Add(time.Minute), time.Now().Add(time.Minute))
}

// writingRecords takes a report while a write is under way.
type writingRecords struct {
	AgentRecords
	during  func()
	written [][]string
}

func (r *writingRecords) SetPulling(_ context.Context, _ uuid.UUID, _ int64, images []string) error {
	r.written = append(r.written, images)
	if during := r.during; during != nil {
		r.during = nil
		during()
	}
	return nil
}

func TestAReportDuringTheWriteOfThePullsIsWrittenToo(t *testing.T) {
	t.Parallel()
	key := uuid.New()
	records := &writingRecords{}
	hub := &AgentHub{
		records: records, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}), pulled: make(chan struct{}, 1),
		pool: newAgentPool(nil, time.Minute), current: map[uuid.UUID]*agentLink{key: {scope: model.NewAgentScope(nil, nil), generation: 2}},
	}
	records.during = func() {
		require.False(t, hub.pool.report(key, protocol.Pool{}), "it equals what the record held before")
	}
	hub.pool.report(key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: routedImage, State: protocol.PullPulling}}})

	hub.recordPulling(t.Context())
	require.Len(t, hub.pulled, 1, "the writer is woken again")
	hub.recordPulling(t.Context())

	require.Equal(t, [][]string{{routedImage}, {}}, records.written)
}

func TestARunsEndNamesAnotherAgentsPullFailureWhereItsOwnNamesNone(t *testing.T) {
	t.Parallel()
	failed, chosen := uuid.New(), uuid.New()
	pool := newAgentPool(nil, time.Minute)
	pool.report(failed, protocol.Pool{Pulls: []protocol.PoolPull{{Image: routedImage, State: protocol.PullRetrying, Failures: 3, Reason: "denied"}}})
	pool.report(chosen, protocol.Pool{})

	require.Equal(t, "denied", pool.PullFailure(chosen, routedImage))
	require.Empty(t, pool.PullFailure(chosen, "example.com/other:1"))
}

// While an agent had no room it pulled nothing: a run's waits for its image count from when the
// agent has room again, which counts as a loss of the image does (B172).
func TestTheWaitForAnImageCountsFromTheAgentsRoom(t *testing.T) {
	t.Parallel()
	routes := newRouting(time.Minute)
	routes.pullWait = time.Hour
	agent := routes.connect(1, 1)
	run := routes.run()
	run.offered = time.Now().Add(-3 * time.Hour)
	run.queuedAt = run.offered
	agent.roomSince = time.Now()

	taker, until := routes.route(&run, routes.imageRoutes())
	require.Nil(t, taker)
	require.Equal(t, agent.roomSince.Add(time.Minute), until)

	routes.hub.pool.report(agent.key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: routedImage, State: protocol.PullPulling}}})
	taker, until = routes.route(&run, routes.imageRoutes())
	require.Nil(t, taker)
	require.Equal(t, agent.roomSince.Add(time.Hour), until)

	late := routes.run() // offered only after the agent had room again
	late.queuedAt, agent.roomSince = time.Now().Add(-2*time.Hour), late.offered.Add(-time.Minute)
	taker, until = routes.route(&late, routes.imageRoutes())
	require.Nil(t, taker)
	require.Equal(t, agent.roomSince.Add(time.Hour), until)

	run.departures, agent.roomSince = imageWaitLimit, time.Now().Add(time.Millisecond)
	_, until = routes.route(&run, routes.imageRoutes())
	require.True(t, until.Before(agent.roomSince.Add(time.Hour)), "an agent whose room comes and goes keeps no run for ever")
}

// The record keeps the images coming, the one being pulled first.
func TestTheImageBeingPulledComesFirst(t *testing.T) {
	t.Parallel()
	pulls := []protocol.PoolPull{{Image: "never", State: protocol.PullRetrying}}
	for range pullingShown {
		pulls = append(pulls, protocol.PoolPull{Image: "queued", State: protocol.PullQueued})
	}
	pulls = append(pulls, protocol.PoolPull{Image: "active", State: protocol.PullPulling})

	images := comingImages(pulls)

	require.Len(t, images, pullingShown)
	require.Equal(t, "active", images[0])
	require.NotContains(t, images, "never")
}

type refusingRecords struct {
	AgentRecords
	refusals int
	written  [][]string
}

func (r *refusingRecords) SetPulling(_ context.Context, _ uuid.UUID, _ int64, images []string) error {
	if r.refusals > 0 {
		r.refusals--
		return errors.New("no database")
	}
	r.written = append(r.written, images)
	return nil
}

func TestAFailedWriteOfThePullsIsTriedAgain(t *testing.T) {
	t.Parallel()
	key := uuid.New()
	records := &refusingRecords{refusals: 1}
	hub := &AgentHub{
		records: records, emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}),
		pool: newAgentPool(nil, time.Minute), current: map[uuid.UUID]*agentLink{key: {scope: model.NewAgentScope(nil, nil), generation: 2}},
	}
	require.True(t, hub.pool.report(key, protocol.Pool{Pulls: []protocol.PoolPull{{Image: routedImage, State: protocol.PullPulling}}}))

	require.Equal(t, reconcileFailed, hub.recordPulling(t.Context()))
	require.Equal(t, reconciled, hub.recordPulling(t.Context()))
	require.Equal(t, reconciled, hub.recordPulling(t.Context()))

	require.Equal(t, [][]string{{routedImage}}, records.written, "once it took, not again")
}
