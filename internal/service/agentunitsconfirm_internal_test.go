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

// An agent that holds an assignment's earlier fence has not got the raised one: its welcome
// delivers it (B83).
func TestAWelcomeSendsTheRaisedFenceOfAnAssignmentItsAgentHolds(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Payload, unit.Fence = unitPayload(), 2
	hello := model.AgentConnection{Holding: []model.HeldRun{{Run: unit.ID, Fence: 1}}}

	frames := dispatch.redeliver(agent, hello, []model.Run{run}, []model.Assignment{unit}, helloActions{})

	require.Len(t, frames, 1)
	require.Equal(t, int64(2), frames[0].Fence)
}

// pausing is a source that hands out one unit and loses the leadership before it answers.
type pausing struct {
	UnitsSource
	run    uuid.UUID
	paused func()
}

func (s pausing) Next(ctx context.Context, _ uuid.UUID, _ int, create func(context.Context, NewAssignment) (model.Assignment, error)) error {
	_, err := create(ctx, NewAssignment{Run: s.run, Attempt: 1, Payload: protocol.UnitAssignment{TimeoutSeconds: 60}})
	s.paused()
	return err
}

// A unit whose commit is answered after the leadership paused is neither taken nor sent: the
// resume delivers it from the record (B81).
func TestAPausedDispatchSendsNoUnit(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	run := unitsRunOn(agent)
	run.ImageDigest = "sha256:known"
	dispatch.ctx, dispatch.hub, dispatch.attemptTimeout = t.Context(), &AgentHub{pool: newAgentPool(nil, 0)}, time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	dispatch.unitRuns[run.ID] = run
	dispatch.source = pausing{run: run.ID, paused: func() { dispatch.Pause(true) }}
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
	require.Empty(t, connection.frames)
	require.Equal(t, 1, agent.freeSlots())
}

// A units run is among the runs the agents execute while it is open and while its build waits, so
// a resynchronisation reads it and an end the feed missed withdraws it (B72, B120).
func TestAUnitsRunIsExecutedUntilItsBuildIsReleased(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	open, ended := unitsRunOn(agent), uuid.New()
	dispatch.unitRuns[open.ID] = open
	dispatch.withheld[ended] = withheldBuild{id: uuid.New(), agent: agent.key, fence: 1}

	require.ElementsMatch(t, []uuid.UUID{open.ID, ended}, dispatch.Executing())
}

// silentSource is a source whose pinned agents cannot be read.
type silentSource struct{ UnitsSource }

func (silentSource) PinnedAgents(context.Context) ([]uuid.UUID, error) {
	return nil, errors.New("the planning is away")
}

// A record read in part is no record: the resume fails on it (B81).
func TestAResumeThatCannotReadThePinnedAgentsFails(t *testing.T) {
	t.Parallel()
	dispatch, _ := newDispatchOf(t, &recordingConnection{})
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.source = silentSource{}

	failures := dispatch.Resumed(context.Background())

	require.ErrorIs(t, errors.Join(failures...), ErrRecordUnread)
}

// An agent that has only queued units pinned to it gets its grace anew at a resume, and is among
// the agents a revocation check reads (B82, B85).
func TestAPinnedAgentIsGracedAnewAndChecked(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	dispatch.hub = &AgentHub{}
	run := unitsRunOn(agent)
	away := uuid.New()
	run.AgentID = &away

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.takeUnitRun(run)
	dispatch.pinned([]uuid.UUID{away})
	dispatch.pinned([]uuid.UUID{away})

	require.Len(t, *delays, 2)
	require.Equal(t, []uuid.UUID{away}, dispatch.ownersLocked())
}

// A unit of a run that was assigned after a resume read the runs is kept: the dispatch knows the
// run since it wrote its build (B81).
func TestAUnitOfARunAssignedDuringAReadIsKept(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	delays := armedDelays(dispatch)
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind = model.AssignmentKindBuild
	dispatch.unitRuns[run.ID] = run

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.takeUnitAssignments([]model.Assignment{build}, nil)

	require.Len(t, *delays, 1)
	require.Positive(t, (*delays)[0], "its backstop, not an end at once")
}

// A units run that ended other than by a cancel gives its units up as "its run ended".
func TestAUnitOfAnErroredRunSaysItsRunEnded(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	dispatch.ctx, dispatch.hub, dispatch.attemptTimeout = t.Context(), &AgentHub{}, time.Second
	dispatch.emitter = wideevent.EmitterFunc(func(*wideevent.Event) {})
	metrics, err := newDispatchMetrics(prometheus.NewRegistry(), "test")
	require.NoError(t, err)
	dispatch.metrics = metrics
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	dispatch.unitRuns[run.ID], dispatch.units[unit.ID] = run, unit
	summaries := make(chan string, 1)
	dispatch.giveUpUnit = func(_ context.Context, _ uuid.UUID, end model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		summaries <- end.Summary
		return &unit, nil
	}

	dispatch.unitsRunEnded(run.ID, model.RunStateFinished)

	select {
	case summary := <-summaries:
		require.Equal(t, model.SummaryRunEnded, summary)
	case <-time.After(10 * time.Second):
		t.Fatal("the unit was never given up")
	}
}
