package service

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The fence of a mark comes from the record alone (B81, B83): whatever fence an agent's hello or a
// refused report names, a fence the record still holds, or has not given yet, is refused to no
// registration. These are Codex's findings 2 to 4 on the marks.
func TestAMarksFenceComesFromTheRecord(t *testing.T) {
	t.Parallel()
	command := func(state model.RunState, fence int64) *model.Run {
		run := &model.Run{State: state}
		if fence > 0 {
			run.Assignment = &model.Assignment{Fence: fence, State: model.AssignmentStateAssigned}
		}
		return run
	}
	unit := func(state model.AssignmentState) *model.Assignment { return &model.Assignment{Fence: 1, State: state} }
	for name, test := range map[string]struct {
		run        *model.Run
		assignment *model.Assignment
		named      int64
		refused    int64 // the newest fence refused, 0 for none
	}{
		"a queued command run without an assignment": {run: command(model.RunStateQueued, 0), named: 1},
		"a command run held at the named fence":      {run: command(model.RunStateRunning, 1), named: 1},
		"a command run held above the named fence":   {run: command(model.RunStateRunning, 3), named: 5, refused: 2},
		"a unit held at the named fence":             {assignment: unit(model.AssignmentStateAssigned), named: 1},
		"a unit given up, a later fence named":       {assignment: unit(model.AssignmentStateGivenUp), named: 2, refused: 1},
		"nothing the record knows":                   {named: 1},
	} {
		for way, tell := range map[string]func(dispatch *AgentDispatch, id uuid.UUID, named int64){
			"a hello": func(dispatch *AgentDispatch, id uuid.UUID, named int64) {
				_, _, err := dispatch.settledOfHeld(t.Context(), model.NewAgentScope(nil, nil), uuid.New(), []model.HeldRun{{Run: id, Fence: named}}, nil)
				require.NoError(t, err)
			},
			"a refused report": func(dispatch *AgentDispatch, id uuid.UUID, named int64) {
				key := uuid.New()
				dispatch.verdictDone(t.Context(), verdictKey{run: id, agent: key}, &pendingVerdict{key: key}, protocol.Finished{Assignment: id, Fence: named}, writtenVerdict{err: model.ErrConflict})
			},
		} {
			t.Run(name+", "+way, func(t *testing.T) {
				t.Parallel()
				dispatch := newGiven(t).dispatch
				id := uuid.New()
				dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
					if test.run == nil {
						return nil, model.ErrNotFound
					}
					run := *test.run
					run.ID = id
					return &run, nil
				}
				dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
					if test.assignment == nil {
						return nil, model.ErrNotFound
					}
					assignment := *test.assignment
					return &assignment, nil
				}
				defer dispatch.beginRead()()

				tell(dispatch, id, test.named)

				dispatch.mutex.Lock()
				defer dispatch.mutex.Unlock()
				if test.refused > 0 {
					require.True(t, dispatch.superseded(id, test.refused))
				}
				require.False(t, dispatch.superseded(id, test.refused+1), "the record does not show it ended")
			})
		}
	}
}

// Codex's finding 4 on the marks: a unit's report refused at fence 2 while the record shows fence 1
// given up leaves fence 2 to be taken and sent.
func TestARefusedUnitReportOfALaterFenceLeavesThatFence(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch, agent := fixture.dispatch, fixture.agent
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	fixture.id, fixture.run, fixture.fence, fixture.gone = unit.ID, run.ID, 1, true
	dispatch.unitRuns[run.ID] = run
	dispatch.takeUnit(unit, dispatch.unitRuns)
	fixture.running = []model.Run{run}
	defer dispatch.beginRead()()

	require.True(t, dispatch.verdictDone(t.Context(), verdictKey{run: unit.ID, agent: agent.key}, &pendingVerdict{key: agent.key}, protocol.Finished{Assignment: unit.ID, Fence: 2}, writtenVerdict{err: model.ErrConflict}))

	unit.Session, unit.Fence, unit.Payload = agent.session, 2, unitPayload()
	fixture.units = []model.Assignment{unit}
	agent.pending = 1
	dispatch.takeBatch(t.Context(), &unitSlots{agent: agent, period: dispatch.period}, fixture.units)
	require.Equal(t, []int64{2}, fixture.sent())
}

// Codex's finding 5 on the marks: a settlement that read an old fence ended, and resumes after the
// next fence was registered, leaves the log to the newer fence.
func TestAnOldFencesEndLeavesTheNewerFencesLog(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch, agent := fixture.dispatch, fixture.agent
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	former := uuid.New()
	fixture.id, fixture.run = unit.ID, run.ID
	dispatch.unitRuns[run.ID] = run
	fixture.running = []model.Run{run}
	unit.Agent = former
	dispatch.takeUnit(unit, dispatch.unitRuns)
	var retry func()
	dispatch.afterFunc = func(_ time.Duration, fire func()) func() bool {
		retry = fire
		return func() bool { return true }
	}
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) { return nil, context.DeadlineExceeded }
	dispatch.Pause(true)
	require.NotEmpty(t, dispatch.Resumed(t.Context()))
	dispatch.Pause(false)
	dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
		ended := unit
		ended.State, ended.EndedAt = model.AssignmentStateGivenUp, new(time.Now())
		unit.Agent, unit.Session, unit.Fence, unit.Payload = agent.key, agent.session, 2, unitPayload()
		fixture.units = []model.Assignment{unit}
		agent.pending = 1
		defer dispatch.beginRead()()
		dispatch.takeBatch(t.Context(), &unitSlots{agent: agent, period: dispatch.period}, fixture.units)
		return &ended, nil
	}
	require.NotNil(t, retry)

	retry()

	require.Equal(t, int64(2), dispatch.running[unit.ID].fence)
	defer dispatch.finishCopy(unit.ID)
	for _, frame := range []struct {
		key   uuid.UUID
		fence int64
		data  string
	}{{former, 1, "old"}, {agent.key, 2, "new"}} {
		require.NoError(t, dispatch.ReceivedLog(frame.key, 0, protocol.EncodeLog(protocol.LogBytes{Assignment: unit.ID, Fence: frame.fence, Data: []byte(frame.data)})))
	}
	log, err := os.ReadFile(dispatch.logs.PathOf(unit.ID, 2))
	require.NoError(t, err)
	require.Equal(t, "new", string(log))
}

// Codex's finding 1 on the marks: a delivery that comes while a welcome is taken up sends nothing
// the welcome's read no longer shows. The window is a few instructions wide, so it is tried often.
func TestADeliveryDuringAWelcomeSendsNoEndedRun(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	dispatch.ctx = t.Context()
	agent.session = uuid.New()
	id := uuid.New()
	ended := model.Run{ID: id, State: model.RunStateRunning, AgentID: &agent.key, Assignment: &model.Assignment{ID: id, Run: id, Agent: agent.key, Session: agent.session, Fence: 1, Payload: []byte(`{}`)}}
	dispatch.commands = map[uuid.UUID]model.Run{id: ended}
	stop := make(chan struct{})
	var delivering sync.WaitGroup
	for range 2 {
		delivering.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					dispatch.deliverLacking()
				}
			}
		})
	}
	defer delivering.Wait()
	defer close(stop)

	for range 20000 {
		dispatch.mutex.Lock()
		agent.greeting, agent.delivered = true, deliveries{}
		dispatch.running[id] = dispatched{agent: agent.key, fence: 1}
		dispatch.mutex.Unlock()

		dispatch.mutex.Lock()
		dispatch.welcomeAssignments(agent, map[uuid.UUID]int64{id: 1}, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: agent.session}, heldRecord{}, helloActions{})
		dispatch.mutex.Unlock()

		agent.sending.Lock()
		sent := len(connection.frames)
		agent.sending.Unlock()
		require.Zero(t, sent, "the read no longer shows the run")
	}
}

// An old fence's end completes no copy of a newer one (Codex's finding 5 on the marks).
func TestAnOldFencesEndCompletesNoNewerCopy(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	id := uuid.New()
	dispatch.copies[id] = &runCopy{agent: agent.key, fence: 2, end: -1, asked: -1}

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	dispatch.endCopy(id, dispatched{agent: agent.key, fence: 1})

	require.False(t, dispatch.copies[id].ending)
}

// Codex's second round on the marks, the blocker: a unit's give-up commits, and before the write
// returns a refused report reads it given up and takes the unit from memory. What was written says
// what is taken up.
func TestAGiveUpWhoseUnitLeftMemoryMeanwhileIsTakenByWhatItWrote(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch, agent := fixture.dispatch, fixture.agent
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	fixture.id, fixture.run, fixture.fence = unit.ID, unit.Run, unit.Fence
	fixture.running = []model.Run{run}
	dispatch.unitRuns[run.ID] = run
	dispatch.takeUnit(unit, dispatch.unitRuns)
	defer dispatch.beginRead()()
	dispatch.giveUpUnit = func(ctx context.Context, id uuid.UUID, end model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		ended, err := unit.GivenUpOn(end)
		require.NoError(t, err)
		fixture.gone = true
		require.True(t, dispatch.unitRefused(ctx, verdictKey{run: id, agent: agent.key}, &pendingVerdict{key: agent.key}, protocol.Finished{Assignment: id, Fence: unit.Fence}, 0))
		require.NotContains(t, dispatch.units, unit.ID)
		return &ended, nil
	}

	require.True(t, dispatch.giveUp(t.Context(), runEnd{run: unit.ID, agent: agent.key, fence: unit.Fence, summary: model.SummaryAgentDidNotReport}))

	require.Equal(t, int64(1), dispatch.endedMeanwhile[unit.ID])
}

// Codex's second round on the marks, the major: a report of an earlier fence that takes a later
// registered one away settles that one too: nothing else is left to settle it.
func TestAnEndThatTakesALaterRegisteredFenceSettlesItToo(t *testing.T) {
	t.Parallel()
	connection := &recordingConnection{}
	dispatch, agent, _ := servingDispatch(t, connection)
	unit := heldUnitOf(agent, uuid.New())
	unit.Fence = 2
	dispatch.units[unit.ID], dispatch.running[unit.ID] = unit, dispatched{agent: agent.key, fence: 2}

	dispatch.unitEnded(finishedAt(unit, 2), agent.key, 1)

	require.NotContains(t, dispatch.running, unit.ID)
	var settled []int64
	for _, frame := range connection.frames {
		if frame, ok := frame.(protocol.Settled); ok {
			settled = append(settled, frame.Fence)
		}
	}
	require.Equal(t, []int64{1, 2}, settled)
}

// A give-up whose commit landed and whose answer was lost is read back from the record, and its
// log's claim goes with it as after any other (B89).
func TestAGiveUpReadBackReleasesTheLostAgentsLog(t *testing.T) {
	t.Parallel()
	fixture := newGiven(t)
	dispatch, agent := fixture.dispatch, fixture.agent
	run := unitsRunOn(agent)
	unit := heldUnitOf(agent, run.ID)
	unit.Kind = model.AssignmentKindBuild
	dispatch.unitRuns[run.ID] = run
	dispatch.takeUnit(unit, dispatch.unitRuns)
	ended := unit
	ended.State, ended.Outcome.Summary, ended.EndedAt = model.AssignmentStateGivenUp, model.SummaryLostAgent, new(time.Now())
	fixture.gone, fixture.units, fixture.run = true, []model.Assignment{ended}, run.ID

	require.True(t, dispatch.giveUp(t.Context(), runEnd{agent: agent.key, run: unit.ID, fence: unit.Fence, unit: true, summary: model.SummaryLostAgent}))

	require.NotContains(t, dispatch.running, unit.ID)
	look, err := dispatch.logs.Look(unit.ID, unit.Fence, unit.Run)
	require.NoError(t, err)
	require.False(t, look.Claimed)
}
