package service

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// An end may leave a unit waiting that a call of the source on its way has not seen: every agent
// with such a call is asked again, not only the one whose assignment ended (B143).
func TestAnEndHasEveryOfferOnItsWayAskedAgain(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	unit := heldUnitOf(agent, uuid.New())
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 1}
	another := &dispatchedAgent{scope: model.NewAgentScope(nil, nil), key: uuid.New(), delivered: deliveries{}}
	dispatch.agents[another.key] = another
	other := &unitOffer{}
	dispatch.offering[another.key] = other
	run := unitsRunOn(agent)
	dispatch.unitRuns[run.ID] = run
	dispatch.source = emptyHanded{}

	dispatch.unitEnded(finishedAt(unit, 1), agent.key, 1)

	require.True(t, other.again)
}

// An end is remembered by its fence: the unit taken again during a read is not dropped for the
// end of the fence before, and what a read from before says of that fence changes nothing.
func TestALowerFenceNeverChangesATakenAgainUnit(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	first := heldUnitOf(agent, uuid.New())
	again := first
	again.Fence = 2
	dispatch.units[first.ID], dispatch.running[first.ID] = first, dispatched{agent: agent.key, fence: 1}
	defer dispatch.beginRead()()
	dispatch.unitEnded(finishedAt(first, 1), agent.key, 1)

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.takeUnitAssignments([]model.Assignment{first}, nil)
	require.NotContains(t, dispatch.units, first.ID, "ended since the read")
	dispatch.takeUnitAssignments([]model.Assignment{again}, nil)
	require.Equal(t, int64(2), dispatch.units[first.ID].Fence)
	dispatch.takeUnit(first, nil)
	require.Equal(t, int64(2), dispatch.units[first.ID].Fence)
	require.Equal(t, int64(2), dispatch.running[first.ID].fence)
}

// A unit taken again writes a log of its own, named by the new fence: neither the old fence's
// bytes nor its frames reach it, and an end of the old fence leaves its claim.
func TestAUnitTakenAgainWritesALogOfItsOwn(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	unit := heldUnitOf(agent, uuid.New())
	dispatch.takeUnit(unit, nil)
	_, err := dispatch.copierOf(agent.key, unit.ID, 1).Append(0, []byte("old"))
	require.NoError(t, err)
	again := unit
	again.Fence = 2
	dispatch.takeUnit(again, nil)

	require.Nil(t, dispatch.copierOf(agent.key, unit.ID, 1))
	require.Zero(t, dispatch.copySize(unit.ID))
	_, err = dispatch.copierOf(agent.key, unit.ID, 2).Append(0, []byte("new"))
	require.NoError(t, err)
	dispatch.mutex.Lock()
	dispatch.endCopy(unit.ID, dispatched{agent: agent.key, fence: 1})
	dispatch.mutex.Unlock()
	look, err := dispatch.logs.Look(unit.ID, 2, unit.Run)
	require.NoError(t, err)
	require.True(t, look.Claimed)
	for fence, content := range map[int64]string{1: "old", 2: "new"} {
		data, err := os.ReadFile(dispatch.logs.PathOf(unit.ID, fence))
		require.NoError(t, err)
		require.Equal(t, content, string(data))
	}
}

// The end of a retaken unit's log is measured against its own fence's file, also once the dispatch
// has forgotten the unit: not the first agent's, shorter or longer (B128, B143).
func TestARetakenUnitsLogEndIsJudgedByItsOwnFile(t *testing.T) {
	t.Parallel()
	for name, take := range map[string]struct {
		first, next string
		claimed     bool
	}{
		"all bytes in, the first file shorter": {first: "old", next: "new log", claimed: false},
		"bytes missing, the first file longer": {first: "a long old log", next: "new", claimed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
			unit := heldUnitOf(agent, uuid.New())
			for _, sent := range []string{take.first, take.next} {
				dispatch.takeUnit(unit, nil)
				_, err := dispatch.copierOf(agent.key, unit.ID, unit.Fence).Append(0, []byte(sent))
				require.NoError(t, err)
				unit.Fence++
			}
			unit.Fence--
			dispatch.unitEnded(finished(unit), agent.key, unit.Fence)

			dispatch.endLog(agent.key, protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: unit.ID, Fence: unit.Fence, Bytes: 7})

			look, err := dispatch.logs.Look(unit.ID, unit.Fence, unit.Run)
			require.NoError(t, err)
			require.Equal(t, take.claimed, look.Claimed)
		})
	}
}

// A log given up with its agent is claimed no longer; one given up for another reason still is,
// and a later fence's is left alone (B89, B128).
func TestALostAgentsClaimIsReleased(t *testing.T) {
	t.Parallel()
	for name, end := range map[string]struct {
		fence   int64
		summary string
		claimed bool
	}{
		"the agent is lost":      {fence: 1, summary: model.SummaryLostAgent},
		"the agent restarted":    {fence: 1, summary: model.SummaryAgentRestarted},
		"the run was cancelled":  {fence: 1, summary: summaryRunCancelled, claimed: true},
		"an earlier fence's end": {fence: 0, summary: model.SummaryLostAgent, claimed: true},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
			unit := heldUnitOf(agent, uuid.New())
			dispatch.takeUnit(unit, nil)

			require.True(t, dispatch.giveUp(t.Context(), runEnd{run: unit.ID, agent: agent.key, fence: end.fence, summary: end.summary, unit: true}))

			look, err := dispatch.logs.Look(unit.ID, 1, unit.Run)
			require.NoError(t, err)
			require.Equal(t, end.claimed, look.Claimed)
		})
	}
}

// What an earlier fence's frame set going does nothing to the copy that has taken its place: the
// unit is taken again while the old connection still sends its resend, and the new copy keeps its
// claim until it has all its bytes (B89, B143).
func TestAnEarlierCopysWorkLeavesTheNextCopyAlone(t *testing.T) {
	t.Parallel()
	asking, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var once sync.Once
	dispatch, agent, _ := servingDispatch(t, countingConnection{sent: func(frame any) {
		if _, resend := frame.(protocol.Resend); resend {
			once.Do(func() {
				close(asking)
				<-release
			})
		}
	}})
	unit := heldUnitOf(agent, uuid.New())
	dispatch.takeUnit(unit, nil)
	old := protocol.LogBytes{Assignment: unit.ID, Fence: 1, Data: []byte("old long bytes")}
	require.NoError(t, dispatch.ReceivedLog(agent.key, 1, protocol.EncodeLog(old)))
	old.Offset = 42 // a gap: the old connection is asked to send again, and blocks there
	go func() { done <- dispatch.ReceivedLog(agent.key, 1, protocol.EncodeLog(old)) }()
	<-asking
	unit.Fence, unit.Agent = 2, uuid.New()
	dispatch.takeUnit(unit, nil)
	require.NoError(t, dispatch.ReceivedLog(unit.Agent, 1, protocol.EncodeLog(protocol.LogBytes{Assignment: unit.ID, Fence: 2, Data: []byte("new")})))
	dispatch.unitEnded(finished(unit), unit.Agent, 2)
	dispatch.endLog(unit.Agent, protocol.LogEnd{Type: protocol.TypeLogEnd, Assignment: unit.ID, Fence: 2, Bytes: 8})

	close(release)
	require.NoError(t, <-done)

	look, err := dispatch.logs.Look(unit.ID, 2, unit.Run)
	require.NoError(t, err)
	require.True(t, look.Claimed, "released with %d of 8 bytes", look.Size)
}

// A resume that reads a build's assignment given up with its agent releases its log at once, as
// the give-up itself does (B89).
func TestAResumeReleasesALostBuildsLog(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, run.Assignment = model.AssignmentKindBuild, &build
	dispatch.takeBuild(run)
	ended := build
	ended.State, ended.Outcome, ended.EndedAt = model.AssignmentStateGivenUp, model.Errored(model.SummaryLostAgent), new(time.Now())
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.readRun = func(_ context.Context, id uuid.UUID) (*model.Run, error) {
		if id == run.ID {
			return &model.Run{ID: run.ID, State: model.RunStateFinished}, nil
		}
		return nil, model.ErrNotFound
	}
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &ended, nil }

	require.Empty(t, dispatch.Resumed(t.Context()))

	look, err := dispatch.logs.Look(build.ID, 1, run.ID)
	require.NoError(t, err)
	require.False(t, look.Claimed)
}

// An end of a unit's earlier taking may be read after the unit was taken again: a retried read
// answers late. It closes nothing of the later taking.
func TestALateEndOfATakingLeavesTheNextTakingsCopy(t *testing.T) {
	for name, end := range map[string]func(model.Assignment) model.Assignment{
		"its agent was lost": func(unit model.Assignment) model.Assignment {
			unit.State, unit.Outcome, unit.EndedAt = model.AssignmentStateGivenUp, model.Errored(model.SummaryLostAgent), new(time.Now())
			return unit
		},
		"its log's bound passed": func(unit model.Assignment) model.Assignment {
			unit.State, unit.Outcome, unit.EndedAt = model.AssignmentStateGivenUp, model.Errored(model.SummaryAgentDidNotReport), new(time.Now().Add(-time.Hour))
			return unit
		},
	} {
		t.Run(name, func(t *testing.T) {
			dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
			run := unitsRunOn(agent)
			first := heldUnitOf(agent, run.ID)
			armedDelays(dispatch)
			dispatch.takeUnitRun(run)
			dispatch.takeUnit(first, dispatch.unitRuns)
			dispatch.Pause(true)
			recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
			dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return nil, context.DeadlineExceeded }
			require.Len(t, dispatch.Resumed(t.Context()), 1)
			dispatch.Pause(false)

			ended := end(first)
			next, err := ended.TakenAgain(uuid.New(), uuid.New(), nil)
			require.NoError(t, err)
			dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
				dispatch.mutex.Lock()
				dispatch.takeUnit(next, dispatch.unitRuns)
				dispatch.mutex.Unlock()
				require.NoError(t, dispatch.ReceivedLog(next.Agent, 1, protocol.EncodeLog(protocol.LogBytes{Assignment: next.ID, Fence: next.Fence, Data: []byte("new")})))
				dispatch.unitEnded(finished(next), next.Agent, next.Fence)
				dispatch.endLog(next.Agent, protocol.LogEnd{Assignment: next.ID, Fence: next.Fence, Bytes: 8})
				return &ended, nil
			}
			require.Empty(t, dispatch.settleEnded(t.Context()))

			require.NoError(t, dispatch.ReceivedLog(next.Agent, 1, protocol.EncodeLog(protocol.LogBytes{Assignment: next.ID, Fence: next.Fence, Offset: 3, Data: []byte("-tail")})))
			look, err := dispatch.logs.Look(next.ID, next.Fence, run.ID)
			require.NoError(t, err)
			require.EqualValues(t, 8, look.Size)
		})
	}
}

// finishedAt is the row of unit ended at fence.
func finishedAt(unit model.Assignment, fence int64) model.Assignment {
	unit.Fence, unit.State = fence, model.AssignmentStateFinished
	return unit
}

// finished is the row of an assignment whose end the record holds.
func finished(assignment model.Assignment) model.Assignment {
	assignment.State = model.AssignmentStateFinished
	return assignment
}

// The read that settles what a pause set aside may answer after the unit was taken and ended at a
// higher fence: the copy of the fence set aside is not claimed anew, and its late bytes land in no
// file (B128).
func TestASettlementOfASupersededFenceClaimsNoCopy(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Fence = 2
	armedDelays(dispatch)
	dispatch.takeUnitRun(run)
	dispatch.takeUnit(unit, dispatch.unitRuns)
	dispatch.Pause(true)
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return nil, context.DeadlineExceeded }
	require.Len(t, dispatch.Resumed(t.Context()), 1)
	dispatch.Pause(false)
	next := unit
	next.Fence, next.Agent = 3, uuid.New()
	dispatch.takeUnit(next, dispatch.unitRuns)
	dispatch.unitEnded(finished(next), next.Agent, next.Fence)
	dispatch.endLog(next.Agent, protocol.LogEnd{Assignment: next.ID, Fence: next.Fence})
	ended := finished(next)
	ended.EndedAt = new(time.Now())
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &ended, nil }

	require.Empty(t, dispatch.settleEnded(t.Context()))
	require.NoError(t, dispatch.ReceivedLog(agent.key, 1, protocol.EncodeLog(protocol.LogBytes{Assignment: unit.ID, Fence: unit.Fence, Data: []byte("late")})))

	require.Nil(t, dispatch.copyOf(unit.ID))
	for _, fence := range []int64{1, unit.Fence} {
		look, err := dispatch.logs.Look(unit.ID, fence, unit.Run)
		require.NoError(t, err)
		require.Zero(t, look.Size, "fence %d", fence)
	}
}

// A unit set aside by a pause and read ended at its own fence takes its late bytes into that
// fence's file (B128).
func TestASettledUnitsCopyIsOfItsOwnFence(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Fence = 2
	armedDelays(dispatch)
	dispatch.takeUnitRun(run)
	dispatch.takeUnit(unit, dispatch.unitRuns)
	dispatch.mutex.Lock()
	dispatch.finishCopy(unit.ID) // as a server that did not open one yet
	dispatch.mutex.Unlock()
	dispatch.Pause(true)
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return nil })
	ended := finished(unit)
	ended.EndedAt = new(time.Now())
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return nil, model.ErrNotFound }
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return &ended, nil }

	require.Empty(t, dispatch.Resumed(t.Context()))

	copied := dispatch.copyOf(unit.ID)
	require.NotNil(t, copied)
	require.Equal(t, unit.Fence, copied.generation)
}
