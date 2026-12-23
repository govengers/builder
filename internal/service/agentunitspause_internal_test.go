package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// servingDispatch is a dispatch that serves, with its metrics, and the give-ups of its builds and
// units as summaries.
func servingDispatch(t *testing.T, connection AgentConnection) (*AgentDispatch, *dispatchedAgent, chan string) {
	t.Helper()
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.ctx, dispatch.hub, dispatch.attemptTimeout = t.Context(), &AgentHub{pool: newAgentPool(nil, 0)}, time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	metrics, err := newDispatchMetrics(prometheus.NewRegistry(), "test")
	require.NoError(t, err)
	dispatch.metrics = metrics
	summaries := make(chan string, 4)
	dispatch.giveUpUnit = func(_ context.Context, _ uuid.UUID, end model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		summaries <- end.Summary
		return &model.Assignment{}, nil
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

// A build whose write is answered after the leadership paused is neither taken nor sent: the
// resume delivers it (B81).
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
	require.Empty(t, dispatch.units)
	require.Empty(t, dispatch.backstops)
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

func (s resumedMeanwhile) Next(ctx context.Context, _ uuid.UUID, _ int, create func(context.Context, NewAssignment) (model.Assignment, error)) error {
	_, err := create(ctx, NewAssignment{Run: s.run, Attempt: 1, Payload: protocol.UnitAssignment{TimeoutSeconds: 60}})
	s.resume()
	return err
}

func (resumedMeanwhile) PinnedAgents(context.Context) ([]uuid.UUID, error) { return nil, nil }

// A call of the source a resume overtook takes nothing: the resume has the record, in which the
// unit may have ended meanwhile (B81).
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

// A welcome settles a build after the units it served, whatever order the agent holds them in
// (B120).
func TestAWelcomeSettlesTheBuildLast(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	build, unit := heldUnitOf(agent, uuid.New()), heldUnitOf(agent, uuid.New())
	build.Kind, build.State = model.AssignmentKindBuild, model.AssignmentStateGivenUp
	unit.State = model.AssignmentStateGivenUp
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	dispatch.readAssignment = func(_ context.Context, id uuid.UUID) (*model.Assignment, error) {
		if id == build.ID {
			return &build, nil
		}
		return &unit, nil
	}

	others, builds, err := dispatch.settledOfHeld(context.Background(), agent.key, []model.HeldRun{{Run: build.ID, Fence: 1}, {Run: unit.ID, Fence: 1}}, nil)

	require.NoError(t, err)
	require.Len(t, others, 1)
	require.Equal(t, unit.ID, others[0].Assignment)
	require.Len(t, builds, 1)
}

// A resume that cannot read how a unit ended settles the run's build only after it has.
func TestABuildWaitsForAUnitWhoseEndIsUnread(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	dispatch.afterFunc = func(time.Duration, func()) func() bool { return func() bool { return true } }
	run := unitsRunOn(agent)
	build, unit := heldUnitOf(agent, run.ID), heldUnitOf(agent, run.ID)
	build.Kind = model.AssignmentKindBuild
	dispatch.unitRuns[run.ID] = run
	dispatch.withheld[run.ID] = withheldBuild{id: build.ID, agent: agent.key, fence: 1}
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 1}
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.readRun = func(_ context.Context, id uuid.UUID) (*model.Run, error) {
		if id == run.ID {
			return &model.Run{ID: run.ID, State: model.RunStateCancelled}, nil
		}
		return nil, model.ErrNotFound
	}
	unit.State = model.AssignmentStateGivenUp
	reads := 0
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		if reads++; reads == 1 {
			return nil, errors.New("the database is away")
		}
		return &unit, nil
	}

	require.NotEmpty(t, dispatch.Resumed(context.Background()))
	require.Empty(t, connection.frames, "the build waits for the unit")
	require.Empty(t, dispatch.settleEnded(context.Background()))

	require.Len(t, connection.frames, 2)
	require.Equal(t, unit.ID, connection.frames[0].(protocol.Settled).Assignment)
	require.Equal(t, build.ID, connection.frames[1].(protocol.Settled).Assignment)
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
}

// A welcome says nothing twice that is queued behind it, and then queues its builds behind those,
// so no build is settled before a unit it served (B120).
func TestAWelcomeQueuesItsBuildsBehindTheQueuedUnits(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	agent := &dispatchedAgent{connection: connection, delivered: deliveries{}}
	unit := protocol.Settled{Type: protocol.TypeSettled, Assignment: uuid.New(), Fence: 1}
	build := protocol.Settled{Type: protocol.TypeSettled, Assignment: uuid.New(), Fence: 1}
	agent.send(unit)

	welcome := agent.lineUp(nil, []protocol.Settled{build})
	agent.open()

	require.Empty(t, welcome)
	require.Equal(t, []any{unit, build}, connection.frames)
}

// A build whose end a welcome reads while a unit of its run is still on an agent is not said yet.
func TestAWelcomeKeepsABuildWhileAUnitOfItsRunIsOut(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	build, unit := heldUnitOf(agent, uuid.New()), heldUnitOf(agent, uuid.New())
	build.Kind, build.State, unit.Run = model.AssignmentKindBuild, model.AssignmentStateGivenUp, build.Run
	dispatch.units[unit.ID] = unit
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &build, nil }

	others, builds, err := dispatch.settledOfHeld(context.Background(), agent.key, []model.HeldRun{{Run: build.ID, Fence: 1}}, nil)

	require.NoError(t, err)
	require.Empty(t, others)
	require.Empty(t, builds)
	require.Contains(t, dispatch.withheld, build.Run)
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

func (s emptyHanded) Next(context.Context, uuid.UUID, int, func(context.Context, NewAssignment) (model.Assignment, error)) error {
	s.calls <- struct{}{}
	if len(s.calls) == 1 {
		s.resume()
	}
	return nil
}

func (emptyHanded) PinnedAgents(context.Context) ([]uuid.UUID, error) { return nil, nil }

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

	require.Eventually(t, func() bool { return len(calls) == 2 }, 10*time.Second, 10*time.Millisecond)
}

// A stale whose write lands after a resume sends the run's next fence itself: the resume read the
// record before it.
func TestAStaleWrittenAfterAResumeIsSent(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	dispatch.hub = &AgentHub{current: map[uuid.UUID]*agentLink{agent.key: {}}}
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

	dispatch.imageMoved(context.Background(), staleRun{agent: agent.key, run: run.ID}, protocol.Stale{Assignment: build.ID, Fence: 1})

	require.Len(t, connection.frames, 1)
	require.Equal(t, int64(2), connection.frames[0].(protocol.Assign).Fence)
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
