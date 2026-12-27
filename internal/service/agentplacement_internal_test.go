package service

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// placement is a routing whose two agents of 8 slots report the image, with the run's key noted
// last for warm.
type placement struct {
	routing
	warm, other *dispatchedAgent
}

func newPlacement(needed bool) (placement, waitingRun) {
	routes := newRouting(time.Hour)
	routes.running, routes.commands, routes.writing = map[uuid.UUID]dispatched{}, map[uuid.UUID]model.Run{}, map[uuid.UUID]dispatched{}
	placed := placement{routing: routes, warm: routes.connect(1, 8), other: routes.connect(2, 8)}
	held := map[string]string{routedImage: "sha256:a"}
	routes.reports(placed.warm, held)
	routes.reports(placed.other, held)
	run := routes.run()
	run.prepares, run.affinity = needed, affinityKey{project: routes.project, recipe: "check", part: "build"}
	return placed, run
}

// runs registers a part on the agent, needed by others or not.
func (p placement) runs(agent *dispatchedAgent, needed bool) {
	id := uuid.New()
	p.running[id] = dispatched{agent: agent.key}
	p.commands[id] = model.Run{ID: id, Files: model.PartFiles{Prepares: needed}, Assignment: &model.Assignment{Session: agent.session}}
}

func (p placement) picked(run waitingRun) *dispatchedAgent {
	agent, _ := p.pick(run)
	return agent
}

// A part that others need goes back to the agent that last executed it only while that agent is
// quiet: at most 1 busy slot, whatever the slack of other runs would allow (B155).
func TestANeededPartKeepsItsAgentOnlyWhileItIsQuiet(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(true)
	placed.AgentDispatch.warm = newAffinityMemory(affinityKeys)
	placed.AgentDispatch.warm.note(run.affinity, placed.warm.key)

	placed.warm.free = 7
	require.Same(t, placed.warm, placed.picked(run), "1 busy slot")
	placed.warm.free = 6
	require.Same(t, placed.other, placed.picked(run), "2 busy slots")
	placed.other.free = 5
	require.Same(t, placed.warm, placed.picked(run), "the most free slots, which the last one has")
}

// A part that others need counts the agents as they are, also one that runs another such part.
func TestANeededPartCountsNoPlacesApart(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(true)
	placed.runs(placed.warm, true)
	placed.warm.free, placed.other.free = 7, 6

	require.Same(t, placed.warm, placed.picked(run))
}

// Every other run counts an agent 4 slots busier for each needed part it runs.
func TestARunCountsAnAgentWithANeededPartFourSlotsBusierForEach(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(false)
	placed.runs(placed.warm, false)
	placed.warm.free, placed.other.free = 7, 3
	require.Same(t, placed.warm, placed.picked(run), "a part no other needs counts as the slot it takes")

	placed.runs(placed.warm, true)
	require.Same(t, placed.warm, placed.picked(run), "3 free slots each as counted: the lower key")
	placed.other.free = 4
	require.Same(t, placed.other, placed.picked(run), "4 against 3")

	placed.runs(placed.warm, true)
	placed.warm.free, placed.other.free = 8, 1
	require.Same(t, placed.other, placed.picked(run), "two parts: 8 less 8 against 1")
}

// The slack of the affinity counts the same way.
func TestTheSlackCountsANeededPartsPlaces(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(false)
	placed.AgentDispatch.warm = newAffinityMemory(affinityKeys)
	placed.AgentDispatch.warm.note(run.affinity, placed.warm.key)
	placed.runs(placed.warm, true)
	placed.warm.free = 7

	placed.other.free = 5
	require.Same(t, placed.warm, placed.picked(run), "5 as counted against 3: within the slack")
	placed.other.free = 6
	require.Same(t, placed.other, placed.picked(run), "5 against 2")
}

// A needed part counts from the moment its assignment is being written, and once.
func TestANeededPartCountsWhileItsAssignmentIsWritten(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(true)
	id := uuid.New()
	placed.writing[id] = run.writtenTo(placed.warm)
	require.Equal(t, map[uuid.UUID]int{placed.warm.key: 4}, placed.placesApart())

	placed.running[id] = dispatched{agent: placed.warm.key}
	placed.commands[id] = model.Run{ID: id, Files: model.PartFiles{Prepares: true}, Assignment: &model.Assignment{Session: placed.warm.session}}
	require.Equal(t, map[uuid.UUID]int{placed.warm.key: 4}, placed.placesApart())
}

// The places apart only rank the agents: a run never waits while one has a free slot, needed parts
// running or not.
func TestNoRunWaitsForThePlacesApartOfANeededPart(t *testing.T) {
	t.Parallel()
	for _, needed := range []bool{false, true} {
		placed, run := newPlacement(needed)
		for range 2 {
			placed.runs(placed.warm, true)
			placed.runs(placed.other, true)
		}
		placed.warm.free, placed.other.free = 0, 1
		require.Same(t, placed.other, placed.picked(run), "needed: %t", needed)
		placed.other.free = 0
		require.Nil(t, placed.picked(run), "no free slot, needed: %t", needed)
	}
}

// The record says which parts others need, so an assignment a server registers from it, at its
// start or after a takeover, counts like one it made itself, until it is dropped.
func TestAnAssignmentTakenFromTheRecordCountsItsNeededPart(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), Files: model.PartFiles{Prepares: true}, AgentID: &agent.key, Assignment: &model.Assignment{Session: agent.session, Fence: 1}}
	plain := model.Run{ID: uuid.New(), AgentID: &agent.key, Assignment: &model.Assignment{Fence: 1}}

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.True(t, dispatch.registerRun(run, agent.key))
	require.True(t, dispatch.registerRun(plain, agent.key))
	require.Equal(t, map[uuid.UUID]int{agent.key: 4}, dispatch.placesApart())

	dispatch.drop(run.ID)
	require.Empty(t, dispatch.placesApart())
}

// An offered part that others need is queued as one.
func TestAnOfferedNeededPartIsQueuedAsOne(t *testing.T) {
	t.Parallel()
	dispatch, _ := newDispatchOf(t, &recordingConnection{})

	dispatch.Offer(model.Run{ID: uuid.New(), Files: model.PartFiles{Prepares: true}}, time.Now())

	require.Len(t, dispatch.queue.waiting, 1)
	require.True(t, dispatch.queue.waiting[0].prepares)
}

// The walk that gives a needed part away marks its assignment before the next run is routed.
func TestTheWalkCountsANeededPartAsSoonAsItGivesItAway(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	agent.runs, agent.free = 8, 8
	dispatch.hub.pool = newAgentPool(nil, time.Hour)
	dispatch.ctx, dispatch.emitter = t.Context(), wideevent.EmitterFunc(func(*wideevent.Event) {})
	reached, over := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(over) })
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		close(reached)
		<-over // the write stays in flight for as long as the test looks
		runtime.Goexit()
		panic("unreachable")
	}

	dispatch.mutex.Lock()
	dispatch.queue.add(waitingRun{run: uuid.New(), prepares: true, offered: time.Now()})
	taken, apart := dispatch.assignGranted(nil), dispatch.placesApart()
	dispatch.mutex.Unlock()
	<-reached

	require.Equal(t, 1, taken)
	require.Equal(t, map[uuid.UUID]int{agent.key: 4}, apart)
}

// A part cancelled while its assignment is written is never sent: it counts no places.
func TestANeededPartEndedWhileWrittenCountsNoPlaces(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(true)
	id := uuid.New()
	placed.writing[id] = run.writtenTo(placed.warm)
	placed.ended = map[uuid.UUID]bool{id: true}

	require.Empty(t, placed.placesApart())
}

// An agent that restarted does not run its former session's parts while they are given up.
func TestAFormerSessionsNeededPartCountsNoPlaces(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(true)
	placed.warm.session = uuid.New()
	placed.runs(placed.warm, true)
	id := uuid.New()
	placed.writing[id] = run.writtenTo(placed.warm)

	placed.warm.session = uuid.New()
	require.Empty(t, placed.placesApart())
}

// Between a restricted and an open agent the free slots count as they are: the places apart only
// rank agents of one kind, in whatever order they are seen (B155, B158).
func TestPlacesApartDoNotOutrankARestrictedAgent(t *testing.T) {
	t.Parallel()
	placed, run := newPlacement(false)
	restricted := placed.connect(3, 6)
	restricted.scope = only("own")
	run.projectName = "own"
	placed.reports(restricted, map[string]string{routedImage: "sha256:a"})
	placed.runs(restricted, true)
	placed.warm.free, placed.other.free = 6, 5
	for range 50 {
		require.Same(t, restricted, placed.picked(run), "6 free slots each: the restricted one")
	}

	placed.runs(placed.warm, true)
	placed.other.free = 7
	for range 50 {
		require.Same(t, placed.other, placed.picked(run), "7 free slots against 6")
	}
}
