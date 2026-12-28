package service

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// servingDispatch is a dispatch that serves, with its metrics, and the give-ups of its builds and
// units as summaries.
func servingDispatch(t *testing.T, connection AgentConnection) (*AgentDispatch, *dispatchedAgent, chan string) {
	t.Helper()
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.ctx, dispatch.hub, dispatch.attemptTimeout = t.Context(), hubHolding(agent), time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	metrics, err := newDispatchMetrics(prometheus.NewRegistry(), "test")
	require.NoError(t, err)
	dispatch.metrics = metrics
	summaries := make(chan string, 4)
	dispatch.giveUpUnit = func(_ context.Context, id uuid.UUID, end model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		summaries <- end.Summary
		return &model.Assignment{ID: id, Agent: end.Agent, Fence: end.Fence, State: model.AssignmentStateGivenUp, Outcome: model.Errored(end.Summary)}, nil
	}
	return dispatch, agent, summaries
}

func awaitSummary(t *testing.T, summaries chan string) string {
	t.Helper()
	select {
	case summary := <-summaries:
		return summary
	case <-time.After(10 * time.Second):
		t.Fatal("nothing was given up")
		return ""
	}
}

// A build whose write is answered after the leadership paused is taken, so nothing has to read it
// again, but not sent: the pause's end delivers it (B81).
func TestAPausedDispatchSendsNoBuild(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, build.Payload = model.AssignmentKindBuild, []byte(`{}`)
	run.Assignment = &build
	dispatch.paused = true

	require.NoError(t, dispatch.afterWrite(agent, waitingRun{run: run.ID}, dispatch.period, &run, nil).failure)

	require.Empty(t, connection.frames)
	require.Contains(t, dispatch.units, build.ID)
	require.Contains(t, dispatch.backstops, build.ID)

	dispatch.Pause(false)

	require.Len(t, connection.frames, 1)
}

// A backstop or a grace that runs out while the dispatch is paused acts once it serves again.
func TestADeadlineThatRanOutInAPauseActsAtItsEnd(t *testing.T) {
	t.Parallel()
	dispatch, agent, summaries := servingDispatch(t, &recordingConnection{})
	var fired []func()
	dispatch.afterFunc = func(_ time.Duration, work func()) func() bool {
		fired = append(fired, work)
		return func() bool { return true }
	}
	unit := heldUnitOf(agent, uuid.New())
	dispatch.units[unit.ID] = unit
	dispatch.paused = true
	dispatch.mutex.Lock()
	dispatch.armEndIn(unit.ID, agent.key, 1, 0, model.SummaryRunEnded)
	away := uuid.New()
	dispatch.armGrace(away)
	dispatch.mutex.Unlock()
	for _, work := range fired {
		work()
	}
	require.Empty(t, summaries)
	require.Contains(t, dispatch.backstops, unit.ID)
	require.Contains(t, dispatch.graces, away)
	read := make(chan struct{}, 8)
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) {
		read <- struct{}{}
		return nil, nil
	}
	dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }

	dispatch.Pause(false)

	require.Equal(t, model.SummaryRunEnded, awaitSummary(t, summaries))
	select {
	case <-read:
	case <-time.After(10 * time.Second):
		t.Fatal("the grace never acted")
	}
}

// resumedMeanwhile is a source that hands out one unit and whose call returns only once the
// leadership was paused and resumed.
type resumedMeanwhile struct {
	UnitsSource
	run    uuid.UUID
	resume func()
}

func (resumedMeanwhile) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Units: 1}}, nil
}

func (s resumedMeanwhile) Next(ctx context.Context, _ uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int, create func(context.Context, NewAssignment) (model.Assignment, error)) error {
	_, err := create(ctx, NewAssignment{Of: knownRun, Run: s.run, Attempt: 1, Payload: protocol.UnitAssignment{TimeoutSeconds: 60}})
	s.resume()
	return err
}

// A call of the source a resume overtook takes nothing that the record no longer shows held: the
// unit may have ended in the pause, which told the dispatch nothing (B81).
func TestAnOfferAResumeOvertookTakesNothing(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:known"
	dispatch.unitRuns[run.ID] = run
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
	dispatch.source = resumedMeanwhile{run: run.ID, resume: func() {
		dispatch.Pause(true)
		dispatch.Resumed(context.Background())
		agent.free = 0
		dispatch.Pause(false)
	}}
	dispatch.createAssignment = func(_ context.Context, assignment model.Assignment) (*model.Assignment, error) {
		assignment.AssignedAt = time.Now()
		return &assignment, nil
	}
	agent.runs, agent.free = 1, 1

	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return nil, model.ErrNotFound }

	dispatch.assign()

	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return len(dispatch.offering) == 0
	}, 10*time.Second, 10*time.Millisecond)
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Empty(t, dispatch.units)
	require.Empty(t, dispatch.backstops)
}

// A build assigned again too often is given up as any build is, so the planning decides it, not
// the run's move.
func TestABuildWhoseImagesKeptMovingIsGivenUp(t *testing.T) {
	t.Parallel()
	dispatch, agent, summaries := servingDispatch(t, &recordingConnection{})
	build := heldUnitOf(agent, uuid.New())
	build.Kind, build.Fence = model.AssignmentKindBuild, model.MaximumReassignments+1
	dispatch.units[build.ID], dispatch.running[build.ID] = build, dispatched{agent: agent.key, fence: build.Fence}

	dispatch.stale(agent.key, 0, protocol.Stale{Type: protocol.TypeStale, Assignment: build.ID, Fence: build.Fence})

	require.Equal(t, model.SummaryImagesMoved, awaitSummary(t, summaries))
	require.Eventually(t, func() bool { // the give-up ends the build's log copy: not past the test
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		_, held := dispatch.running[build.ID]
		return !held
	}, 10*time.Second, time.Millisecond)
}

// A build's write whose answer was lost is taken for done only while the build is still held: an
// ended one is not assigned again.
func TestALostBuildAnswerIsNotTakenAfterTheBuildEnded(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, build.State, build.Session = model.AssignmentKindBuild, model.AssignmentStateFinished, agent.session
	run.Assignment = &build
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &run, nil }

	_, err := dispatch.assignedBefore(context.Background(), run.ID, agent)

	require.ErrorIs(t, err, model.ErrConflict)
}

// A resume takes a units run it finds running out of the waiting ones.
func TestAResumeDequeuesARunningUnitsRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	dispatch.queue.waiting = []waitingRun{{run: run.ID}}
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()

	dispatch.resumeRuns([]model.Run{run})

	require.Empty(t, dispatch.queue.waiting)
}

// emptyHanded is a source whose first call a resume overtakes, and which answers no unit.
type emptyHanded struct {
	UnitsSource
	calls  chan struct{}
	resume func()
}

func (emptyHanded) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Units: 1}}, nil
}

func (s emptyHanded) Next(context.Context, uuid.UUID, map[uuid.UUID]bool, map[uuid.UUID]int, func(context.Context, NewAssignment) (model.Assignment, error)) error {
	s.calls <- struct{}{}
	if len(s.calls) == 1 {
		s.resume()
	}
	return nil
}

// A call a resume overtook is made again, though it answered nothing: it held the slot through the
// resume.
func TestAnOvertakenOfferIsAskedAgain(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
	calls := make(chan struct{}, 4)
	dispatch.source = emptyHanded{calls: calls, resume: func() {
		dispatch.Pause(true)
		dispatch.Resumed(context.Background())
		dispatch.Pause(false)
	}}
	agent.runs, agent.free = 1, 1

	dispatch.assign()

	// The second call holds the slot until it returns, after it was counted.
	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return len(calls) == 2 && len(dispatch.offered) == 0
	}, 10*time.Second, 10*time.Millisecond)
}

// A stale whose write lands after a resume sends the run's next fence itself: the resume read the
// record before it.
func TestAStaleWrittenAfterAResumeIsSent(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	dispatch.hub = &AgentHub{current: map[uuid.UUID]*agentLink{agent.key: {scope: model.NewAgentScope(nil, nil)}}, pool: newAgentPool(nil, 0)}
	dispatch.verdictBackoff = func(int) time.Duration { return time.Millisecond }
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, build.Payload, build.Session = model.AssignmentKindBuild, []byte(`{}`), agent.session
	dispatch.units[build.ID], dispatch.running[build.ID] = build, dispatched{agent: agent.key, fence: 1}
	attempts := 0
	dispatch.moveImage = func(context.Context, uuid.UUID, uuid.UUID, int64, map[string]string) (*model.Run, error) {
		if attempts++; attempts == 1 {
			dispatch.mutex.Lock()
			dispatch.period++ // a pause and its resume, which read the build at fence 1
			dispatch.mutex.Unlock()
			return nil, errors.New("not the leader")
		}
		moved := build
		moved.Fence = 2
		written := run
		written.Assignment = &moved
		return &written, nil
	}

	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
		moved, written := build, run // the record read again shows the build still held
		moved.Fence, written.Assignment = 2, &moved
		return &written, nil
	}

	dispatch.imageMoved(context.Background(), staleRun{agent: agent.key, run: run.ID}, protocol.Stale{Assignment: build.ID, Fence: 1})

	require.Len(t, connection.frames, 1)
	require.Equal(t, int64(2), connection.frames[0].(protocol.Assign).Fence)
}

// Whatever happens for an agent while its call of the source runs has it asked again, its slots
// all held by the call though they are: a report of its images here (B143).
func TestAnOfferAnEventOvertookIsAskedAgain(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	calls := make(chan struct{}, 4)
	dispatch.source = emptyHanded{calls: calls, resume: dispatch.PoolChanged}
	agent.runs, agent.free = 1, 1

	dispatch.assign()

	require.Eventually(t, func() bool { return len(calls) == 2 }, 10*time.Second, 10*time.Millisecond)
}

// knownPool reports the image the units runs of these tests run in: no project, no reference.
func knownPool() protocol.Pool {
	return protocol.Pool{Projects: []protocol.PoolProject{{Digests: map[string]string{"": "sha256:known"}}}}
}

// hubHolding is a hub whose pool has the agent's report of knownPool.
func hubHolding(agent *dispatchedAgent) *AgentHub {
	hub := &AgentHub{pool: newAgentPool(nil, 0)}
	hub.pool.report(agent.key, knownPool())
	return hub
}

// While allocation is held the source is asked for no unit, also not by an offer that returns and
// offers again (B139).
func TestAHeldDispatchAsksTheSourceForNoUnit(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	dispatch.source, dispatch.holding = resumedMeanwhile{run: run.ID}, true
	agent.runs, agent.free = 1, 1

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.offerTo(agent)

	require.Empty(t, dispatch.offering)
	require.Zero(t, agent.pending)
}

// Two agents offered at once share a project's last place: the slots one call holds count as
// executing until it gives them back (B139).
func TestAProjectsLimitHoldsAcrossTwoCalls(t *testing.T) {
	t.Parallel()
	dispatch, first, _ := servingDispatch(t, &recordingConnection{})
	second := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	dispatch.agents[second.key] = second
	first.runs, first.free, second.runs, second.free = 2, 2, 2, 2
	project := uuid.New()
	dispatch.queue.limits = map[uuid.UUID]int{project: 1}
	waiting := []model.WaitingUnits{{Project: project, Units: 4}}
	call := func(agent *dispatchedAgent) *unitSlots {
		return &unitSlots{agent: agent, period: dispatch.period, offered: map[uuid.UUID]int{}}
	}
	one, other := call(first), call(second)

	require.Equal(t, map[uuid.UUID]int{project: 1}, dispatch.splitSlots(one, waiting))
	require.Empty(t, dispatch.splitSlots(other, waiting))
	require.Equal(t, 1, first.pending)

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.release(one)
	require.Zero(t, first.pending)
	require.Empty(t, dispatch.offered)
}

// A queued run the share counted for this agent that goes to another one after all leaves its slot
// to the units: it is shared again (B139).
func TestASlotOfARunThatWentElsewhereGoesToTheUnits(t *testing.T) {
	t.Parallel()
	dispatch, spare, _ := servingDispatch(t, &recordingConnection{})
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.UUID{1}, connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	other := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.UUID{2}, connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	delete(dispatch.agents, spare.key)
	dispatch.agents[agent.key], dispatch.agents[other.key] = agent, other
	agent.runs, agent.free, other.runs, other.free = 2, 2, 2, 2
	release := make(chan struct{})
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		<-release
		return nil, errOvertaken
	}
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	project := uuid.New()
	dispatch.queue.add(waitingRun{run: uuid.New(), project: uuid.New(), queuedAt: start.Add(time.Second)})
	slots := &unitSlots{agent: agent, period: dispatch.period, offered: map[uuid.UUID]int{}}

	quota := dispatch.splitSlots(slots, []model.WaitingUnits{{Project: project, Units: 4, Since: start}})

	require.Equal(t, map[uuid.UUID]int{project: 2}, quota)
	dispatch.mutex.Lock()
	require.Equal(t, 2, agent.pending)
	require.Equal(t, 1, other.pending, "the run went to the other agent")
	dispatch.paused = true
	dispatch.mutex.Unlock()
	close(release)
	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return other.pending == 0
	}, 10*time.Second, 5*time.Millisecond)
}

// A call whose agent takes nothing anymore shares no slot, and gives no queued run one either:
// that is assign's, for whose turn it is then (B139).
func TestACallOfAnAgentThatTakesNothingAssignsNoRun(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	other := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	dispatch.agents[other.key] = other
	other.runs, other.free = 2, 2 // the calling agent has no slot
	dispatch.queue.add(waitingRun{run: uuid.New(), project: uuid.New()})

	quota := dispatch.splitSlots(&unitSlots{agent: agent, period: dispatch.period, offered: map[uuid.UUID]int{}}, nil)

	require.Empty(t, quota)
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Empty(t, dispatch.writing)
}

// A units run whose project is at its limit waits for a slot, not for an agent: no wait for one is
// armed (B139, B143).
func TestARunAtItsProjectsLimitWaitsForNoAgent(t *testing.T) {
	t.Parallel()
	dispatch, agent, source := waitingDispatch(t)
	dispatch.queue.limits = map[uuid.UUID]int{uuid.Nil: 1}
	dispatch.running[uuid.New()] = dispatched{agent: agent.key}
	agent.runs, agent.free = 1, 0

	dispatch.assign()

	require.Empty(t, source.armed)
}

// onePlace has one unit of one project waiting; asked names each agent the source is asked for,
// which gets nothing: meanwhile runs within the first call.
type onePlace struct {
	UnitsSource
	project   uuid.UUID
	asked     chan uuid.UUID
	meanwhile func()
	once      *sync.Once
}

func (s onePlace) Waiting(context.Context, []uuid.UUID) ([]model.WaitingUnits, error) {
	return []model.WaitingUnits{{Project: s.project, Units: 1}}, nil
}

func (s onePlace) Next(_ context.Context, agent uuid.UUID, _ map[uuid.UUID]bool, _ map[uuid.UUID]int, _ func(context.Context, NewAssignment) (model.Assignment, error)) error {
	s.asked <- agent
	s.once.Do(s.meanwhile)
	return nil
}

// A project's last place a call held for an agent that then drains or loses the image goes to the
// other agent, with no other event (B139).
func TestAPlaceGivenBackUnusedIsOfferedToTheOtherAgent(t *testing.T) {
	t.Parallel()
	for name, leave := range map[string]func(*AgentDispatch, *dispatchedAgent){
		"the first agent drains": func(_ *AgentDispatch, agent *dispatchedAgent) { agent.draining = true },
		"the first agent loses the image": func(dispatch *AgentDispatch, agent *dispatchedAgent) {
			dispatch.hub.pool.report(agent.key, protocol.Pool{})
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			placeGivenBack(t, leave)
		})
	}
}

// placeGivenBack lets leave happen to the first agent while its call holds the project's place.
func placeGivenBack(t *testing.T, leave func(*AgentDispatch, *dispatchedAgent)) {
	t.Helper()
	dispatch, first, _ := servingDispatch(t, &recordingConnection{})
	second := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	dispatch.agents[second.key] = second
	dispatch.hub.pool.report(second.key, knownPool())
	first.runs, first.free, second.runs, second.free = 1, 1, 1, 1
	run := unitsRunOn(first) // of the project the known pool reports
	dispatch.unitRuns[run.ID] = run
	dispatch.queue.limits = map[uuid.UUID]int{run.ProjectID: 1}
	source := onePlace{project: run.ProjectID, asked: make(chan uuid.UUID, 8), once: &sync.Once{}}
	source.meanwhile = func() { // the second agent's call runs through, while the first holds the place
		dispatch.mutex.Lock()
		leave(dispatch, first)
		dispatch.offerTo(second)
		dispatch.mutex.Unlock()
		assert.Eventually(t, func() bool {
			dispatch.mutex.Lock()
			defer dispatch.mutex.Unlock()
			return dispatch.offering[second.key] == nil
		}, 10*time.Second, time.Millisecond)
	}
	dispatch.source = source

	dispatch.mutex.Lock()
	dispatch.offerTo(first)
	dispatch.mutex.Unlock()

	next := func() uuid.UUID {
		select {
		case agent := <-source.asked:
			return agent
		case <-time.After(10 * time.Second):
			require.Fail(t, "the unit waits beside a free agent")
			return uuid.Nil
		}
	}
	require.Equal(t, first.key, next())
	require.Equal(t, second.key, next())
	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return len(dispatch.offering) == 0
	}, 10*time.Second, time.Millisecond)
	require.Empty(t, source.asked, "and the offers end")
}

// A run routed to another agent leaves its slot to the unit whose turn it is, not to a run younger
// than the unit (B139).
func TestARunThatWentElsewhereLeavesItsSlotToTheOlderUnit(t *testing.T) {
	t.Parallel()
	dispatch, spare, _ := servingDispatch(t, &recordingConnection{})
	agent := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.UUID{2}, connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	other := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.UUID{1}, connection: &recordingConnection{}, delivered: deliveries{}, opened: true}
	delete(dispatch.agents, spare.key)
	dispatch.agents[agent.key], dispatch.agents[other.key] = agent, other
	agent.runs, agent.free, other.runs, other.free = 2, 2, 1, 1
	release := make(chan struct{})
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		<-release
		return nil, errOvertaken
	}
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	queued := func(seconds int) uuid.UUID {
		id := uuid.New()
		dispatch.queue.add(waitingRun{run: id, project: uuid.New(), queuedAt: start.Add(time.Duration(seconds) * time.Second)})
		return id
	}
	queued(0)
	queued(1)
	youngest := queued(3)
	project := uuid.New()
	slots := &unitSlots{agent: agent, period: dispatch.period, offered: map[uuid.UUID]int{}}

	quota := dispatch.splitSlots(slots, []model.WaitingUnits{{Project: project, Units: 1, Since: start.Add(2 * time.Second)}})

	require.Equal(t, map[uuid.UUID]int{project: 1}, quota)
	dispatch.mutex.Lock()
	require.True(t, dispatch.queue.has(youngest), "the youngest run waits")
	dispatch.paused = true
	dispatch.mutex.Unlock()
	close(release)
	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return len(dispatch.writing) == 0
	}, 10*time.Second, 5*time.Millisecond)
}
