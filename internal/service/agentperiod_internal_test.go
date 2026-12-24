package service

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A give-up begun on a cancellation that a failover takes back ends with the pause: its retry
// never writes against the build the record shows again (B162).
func TestAGiveUpBegunBeforeAPauseEndsWithIt(t *testing.T) {
	t.Parallel()
	frames := make(sentFrames, 4)
	dispatch, agent, _ := servingDispatch(t, frames)
	agent.session = uuid.New()
	run := unitsRunOn(agent)
	build := heldUnitOf(agent, run.ID)
	build.Kind, build.Session, build.Payload = model.AssignmentKindBuild, agent.session, unitPayload()
	run.Assignment = &build
	dispatch.takeBuild(run)
	agent.delivered[build.ID] = 1
	recordOf(dispatch, func() []model.Run { return []model.Run{run} }, func() []model.Assignment { return []model.Assignment{build} })
	dispatch.hub.standbys = true
	begun, ended := make(chan struct{}), make(chan error, 1)
	dispatch.giveUpUnit = func(ctx context.Context, _ uuid.UUID, _ model.GiveUp, _ func(context.Context, model.Assignment) error) (*model.Assignment, error) {
		close(begun)
		<-ctx.Done() // the write is out until the pause ends it
		ended <- ctx.Err()
		return nil, ctx.Err()
	}
	cancelled := run
	cancelled.State = model.RunStateCancelled

	dispatch.Pause(true)
	dispatch.Withdraw(cancelled)
	<-begun
	require.Empty(t, dispatch.Resumed(t.Context()))
	dispatch.Pause(false)

	select {
	case err := <-ended:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Minute): //nolint:forbidigo // bounds the wait for the give-up's end
		t.Fatal("the give-up outlives its leading period")
	}
	require.Empty(t, frames)
	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.Equal(t, int64(1), dispatch.running[build.ID].fence, "the record shows the build held")
}

// What a resume that failed read of a write still out does not register it once a later resume
// shows its run queued again (B162).
func TestAWritesFoundRunLivesNoLongerThanItsPeriod(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, make(sentFrames, 4))
	id := uuid.New()
	now := time.Now()
	queued := model.Run{ID: id, State: model.RunStateQueued}
	running := model.Run{ID: id, State: model.RunStateRunning, AgentID: &agent.key, StartedAt: &now, Assignment: &model.Assignment{ID: id, Run: id, Kind: model.AssignmentKindCommand, Fence: 1, Agent: agent.key, State: model.AssignmentStateAssigned}}
	dispatch.writing[id], dispatch.inflight[agent.key], agent.pending = dispatched{agent: agent.key}, 1, 1
	defer dispatch.beginRead()()
	lost := false
	recordOf(dispatch, func() []model.Run {
		if lost {
			return nil
		}
		return []model.Run{running}
	}, func() []model.Assignment { return nil })
	dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &queued, nil }
	dispatch.hub.standbys = true
	dispatch.Pause(true)
	require.Empty(t, dispatch.Resumed(t.Context()))
	dispatch.Pause(true) // the resume was not confirmed
	lost = true
	require.Empty(t, dispatch.Resumed(t.Context()))
	dispatch.Pause(false)

	dispatch.afterWrite(agent, waitingRun{run: id}, 0, nil, errors.New("the commit's answer was lost"))

	require.True(t, dispatch.queue.has(id), "it waits again")
	require.Zero(t, dispatch.running[id].fence)
}

// A run whose own row shows it held by the agent under its fence is never settled, also when the
// bounded list of what the agent holds left it out (B162).
func TestAWelcomeNeverSettlesAPairItsRowShowsHeld(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, make(sentFrames, 4))
	dispatch.hub.standbys = true
	id := uuid.New()
	for name, run := range map[string]model.Run{
		"a command run": {ID: id, State: model.RunStateRunning, AgentID: &agent.key, Assignment: &model.Assignment{ID: id, Agent: agent.key, Fence: 1, State: model.AssignmentStateAssigned}},
		"a unit":        {},
	} {
		dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) {
			if name == "a unit" {
				return nil, model.ErrNotFound
			}
			return &run, nil
		}
		dispatch.readAssignment = func(context.Context, uuid.UUID) (*model.Assignment, error) {
			return &model.Assignment{ID: id, Agent: agent.key, Fence: 1, State: model.AssignmentStateAssigned}, nil
		}

		settled, _, err := dispatch.settledOfHeld(t.Context(), model.NewAgentScope(nil, nil), agent.key, []model.HeldRun{{Run: id, Fence: 1}}, nil)

		require.NoError(t, err, name)
		require.Empty(t, settled, name)
	}
}

// A period's end drops what was noted for the writes out and the retry that ran on its context.
func TestAPeriodsEndDropsItsEndedMarksAndItsRetry(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, make(sentFrames, 4))
	dispatch.hub.standbys = true
	stopped := false
	dispatch.ended[uuid.New()] = true
	dispatch.settleArmed, dispatch.settleStop = true, func() bool { stopped = true; return true }

	dispatch.Pause(true)

	require.Empty(t, dispatch.ended)
	require.True(t, stopped)
	require.False(t, dispatch.settleArmed, "the next resume arms its own")
}

// withdrawnAdmission is a leadership that lost its admission and whose pause the dispatch has not
// heard of yet.
type withdrawnAdmission struct{ AgentLeadership }

func (withdrawnAdmission) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	ended, cancel := context.WithCancel(ctx)
	cancel()
	return ended, cancel
}

// From the loss of the admission on, ahead of the pause's hooks, nothing that rests on a read goes
// out: no `settled`, no assign, no welcome, and no connection is closed for it (B162).
func TestNothingGoesOutOnceTheAdmissionIsWithdrawn(t *testing.T) {
	t.Parallel()
	frames := &closedWith{}
	dispatch, agent, _ := servingDispatch(t, frames)
	dispatch.hub.standbys = true
	agent.session = uuid.New()
	id, now := uuid.New(), time.Now()
	run := model.Run{ID: id, State: model.RunStateRunning, AgentID: &agent.key, StartedAt: &now, Assignment: &model.Assignment{ID: id, Run: id, Kind: model.AssignmentKindCommand, Agent: agent.key, Session: agent.session, Fence: 1, State: model.AssignmentStateAssigned}}
	require.True(t, dispatch.registerRun(run, agent.key))
	period := dispatch.periodSoFar()
	dispatch.hub.leader = withdrawnAdmission{}

	dispatch.tell(agent, period, settledFrame(id, 1, model.RunStateFinished, false), nil)
	dispatch.mutex.Lock()
	_, sent, err := dispatch.sendHeld(agent, id)
	if !sent { // a sent one took the mutex along
		dispatch.mutex.Unlock()
	}

	require.NoError(t, err)
	require.False(t, sent)
	require.True(t, dispatch.unconfirmedSince(period), "a welcome is refused")
	require.Empty(t, frames.frames)
	require.Zero(t, frames.code)
}

// While the leader is paused there is no leading period: what starts then ends at once, and the
// resume takes it from the record. The resume's own work runs on the next period (B162).
func TestNoLeadingPeriodIsLiveWhilePaused(t *testing.T) {
	t.Parallel()
	dispatch, _, _ := servingDispatch(t, make(sentFrames, 4))
	dispatch.hub.standbys = true
	live := func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return dispatch.leadingContext().Err() == nil
	}
	require.True(t, live())

	dispatch.Pause(true)
	require.False(t, live())

	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.hub.standbys = true // recordOf set another hub
	require.Empty(t, dispatch.Resumed(t.Context()))
	require.True(t, live(), "the resume's own work")

	dispatch.Pause(true)
	dispatch.Pause(false)
	require.True(t, live(), "a pause no resume ends, as the start's")
}

// A welcome whose read a pause overtook takes nothing of it (B162).
func TestAWelcomeThatAPauseOvertookTakesNothing(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	id, now := uuid.New(), time.Now()
	run := model.Run{ID: id, State: model.RunStateRunning, AgentID: &agent.key, StartedAt: &now, Assignment: &model.Assignment{ID: id, Run: id, Kind: model.AssignmentKindCommand, Agent: agent.key, Session: agent.session, Fence: 1, State: model.AssignmentStateAssigned}}
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.hub.standbys = true // recordOf set another hub
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return []model.Run{run}, nil }
	dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) {
		dispatch.Pause(true)
		require.Empty(t, dispatch.Resumed(t.Context()))
		dispatch.Pause(false)
		return nil, nil
	}

	_, err := dispatch.Connected(t.Context(), agent.key, 2, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: agent.session}, &recordingConnection{})

	require.ErrorIs(t, err, errNotConfirmed)
	require.NotContains(t, dispatch.running, id)
}

// closeCodes is a connection that says what it was closed with, from any goroutine.
type closeCodes chan int

func (closeCodes) Send(any) error             { return nil }
func (c closeCodes) Close(code int, _ string) { c <- code }

// An image move whose answer comes after its period is thrown away; without standbys the write's
// commit is taken up by the row read since, never by the answer (B162).
func TestALateImageMoveDoesNotReplaceWhatWasConfirmed(t *testing.T) {
	t.Parallel()
	for _, standbys := range []bool{true, false} {
		t.Run(fmt.Sprint("standbys ", standbys), func(t *testing.T) {
			t.Parallel()
			given := newGiven(t)
			given.id = uuid.New()
			dispatch, agent := given.dispatch, given.agent
			before, moved := given.commandRun(1), given.commandRun(2)
			before.Assignment.State, moved.Assignment.State = model.AssignmentStateAssigned, model.AssignmentStateAssigned
			given.running = []model.Run{before}
			dispatch.hub.standbys = standbys
			dispatch.hub.current[agent.key] = &agentLink{scope: model.NewAgentScope(nil, nil), generation: agent.generation, connection: given.connection}
			dispatch.registerRun(before, agent.key)
			dispatch.inflight[agent.key]++
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &before, nil }
			anew := closeCodes(make(chan int, 1))
			dispatch.moveImage = func(context.Context, uuid.UUID, uuid.UUID, int64, map[string]string) (*model.Run, error) {
				dispatch.Pause(true)
				require.Empty(t, dispatch.Resumed(t.Context()))
				dispatch.Pause(false)
				// the agent's new connection, whose hello the record may have answered before this
				dispatch.hub.current = map[uuid.UUID]*agentLink{agent.key: {scope: model.NewAgentScope(nil, nil), generation: agent.generation, connection: anew}}
				return &moved, nil
			}
			dispatch.mutex.Lock()
			ctx := dispatch.leadingContext()
			dispatch.mutex.Unlock()

			dispatch.imageMoved(ctx, staleRun{agent: agent.key, generation: agent.generation, run: given.id}, protocol.Stale{Assignment: given.id, Fence: 1})

			require.Equal(t, int64(1), dispatch.running[given.id].fence)
			if standbys {
				select {
				case code := <-anew:
					require.Equal(t, protocol.CloseNotLeader, code, "it asks anew")
				case <-t.Context().Done():
				case <-time.After(10 * time.Second): //nolint:forbidigo // bounds a close that never comes
					t.Fatal("its connection was not closed to ask anew")
				}
			} else {
				require.Empty(t, anew)
			}
		})
	}
}
