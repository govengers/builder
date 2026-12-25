package service

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testwait"
)

// confirming is a leadership whose confirmation is the test's.
type confirming struct {
	AgentLeadership
	confirm func() error
}

func (confirming) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return ctx, func() {}
}

func (c confirming) Confirm(context.Context) error { return c.confirm() }

// onARead has one of the ways tell an agent `settled` on a mere read; told receives what went to
// it. leads sets the leadership under it, after the dispatch is arranged.
type onARead func(t *testing.T, told sentFrames, leads func(*AgentDispatch))

func endedCommandRun(agent *dispatchedAgent) (running, ended model.Run) {
	id, now := uuid.New(), time.Now()
	running = model.Run{ID: id, State: model.RunStateRunning, AgentID: &agent.key, StartedAt: &now, Assignment: &model.Assignment{
		ID: id, Run: id, Kind: model.AssignmentKindCommand, Agent: agent.key, Session: agent.session, Fence: 1, State: model.AssignmentStateAssigned,
	}}
	ended = running
	ended.State = model.RunStateCancelled
	return running, ended
}

func waysToTellOnARead() map[string]onARead {
	serving := func(t *testing.T, told sentFrames) (*AgentDispatch, *dispatchedAgent) {
		t.Helper()
		dispatch, agent, _ := servingDispatch(t, told)
		agent.session = uuid.New()
		return dispatch, agent
	}
	return map[string]onARead{
		"the change feed": func(t *testing.T, told sentFrames, leads func(*AgentDispatch)) {
			dispatch, agent := serving(t, told)
			running, ended := endedCommandRun(agent)
			require.True(t, dispatch.registerRun(running, agent.key))
			leads(dispatch)
			dispatch.Withdraw(ended) // answers without waiting for the confirmation
		},
		"a resume's retry": func(t *testing.T, told sentFrames, leads func(*AgentDispatch)) {
			dispatch, agent := serving(t, told)
			_, ended := endedCommandRun(agent)
			held := dispatched{agent: agent.key, fence: 1}
			dispatch.settling = map[uuid.UUID]dispatched{ended.ID: held}
			leads(dispatch)
			dispatch.settle(t.Context(), ended.ID, held, endRead{run: &ended, end: endOfRun(ended), period: dispatch.periodSoFar()})
		},
		"a refused report": func(t *testing.T, told sentFrames, leads func(*AgentDispatch)) {
			dispatch, agent := serving(t, told)
			_, ended := endedCommandRun(agent)
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &ended, nil }
			leads(dispatch)
			require.True(t, dispatch.settleRepeated(t.Context(), agent.key, agent.generation, protocol.Finished{Assignment: ended.ID, Fence: 1}))
		},
		"a welcome": func(t *testing.T, told sentFrames, leads func(*AgentDispatch)) {
			dispatch, agent := serving(t, told)
			_, ended := endedCommandRun(agent)
			recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
			dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, nil }
			dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }
			dispatch.readRun = func(context.Context, uuid.UUID) (*model.Run, error) { return &ended, nil }
			leads(dispatch)
			welcome, err := dispatch.Connected(t.Context(), agent.key, 2, model.AgentConnection{
				Session: agent.session, Holding: []model.HeldRun{{Run: ended.ID, Fence: 1}},
			}, told)
			if err != nil {
				require.ErrorIs(t, err, errNotConfirmed)
				return
			}
			for _, settled := range welcome.Settled {
				told <- settled
			}
		},
	}
}

// What an agent is told on a mere read goes only after a confirmation made after the read, and one
// that fails tells nothing: a commit is acknowledged only once everything before it is on the
// second instance (B162).
func TestNothingIsToldOnAReadThatIsNotConfirmed(t *testing.T) {
	t.Parallel()
	for name, way := range waysToTellOnARead() {
		for outcome, answer := range map[string]error{"confirmed": nil, "not confirmed": database.ErrCommitUnconfirmed} {
			t.Run(name+", "+outcome, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					told, asked, answered := make(sentFrames, 4), make(chan int, 1), make(chan struct{})

					way(t, told, func(dispatch *AgentDispatch) {
						if dispatch.hub == nil {
							dispatch.hub = &AgentHub{}
						}
						dispatch.hub.standbys = true
						dispatch.hub.leader = confirming{confirm: func() error {
							asked <- len(told)
							defer close(answered)
							return answer
						}}
					})

					select {
					case before := <-asked:
						require.Zero(t, before, "nothing goes ahead of the confirmation")
					case <-time.After(10 * time.Second): //nolint:forbidigo // bounds a confirmation never asked for
						t.Fatal("no confirmation was made")
					}
					<-answered
					if answer != nil {
						// the bubble's time: a loaded host delays nothing past the look
						testwait.Never(t, func() bool { return len(told) > 0 }, time.Minute, time.Second)
						return
					}
					require.Eventually(t, func() bool { return len(told) > 0 }, 10*time.Second, 10*time.Millisecond)
					require.IsType(t, protocol.Settled{}, <-told)
				})
			})
		}
	}
}

// A unit's end read back is confirmed until it is, or until its leading period is over: the
// dispatch keeps the unit no longer than that (B162).
func TestAUnitsEndReadBackIsConfirmedAgain(t *testing.T) {
	t.Parallel()
	for name, confirmed := range map[string]bool{"until it is": true, "until it is late": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			held := holdAVerdict(t)
			leading, end := context.WithCancel(held.leading())
			defer end()
			attempts := 0
			held.dispatch.hub.leader = confirming{confirm: func() error {
				require.Empty(t, held.frames, "nothing goes ahead of the confirmation")
				switch attempts++; {
				case attempts < 3:
					return database.ErrCommitUnconfirmed
				case confirmed:
					return nil
				}
				end()
				return database.ErrCommitUnconfirmed
			}}

			took := held.dispatch.readUnitEnded(leading, *held.ended(), held.agent.key, held.unit.Fence)

			require.Equal(t, 3, attempts)
			require.Equal(t, confirmed, took)
			if confirmed {
				require.IsType(t, protocol.Settled{}, <-held.frames)
				return
			}
			require.Contains(t, held.dispatch.units, held.unit.ID, "the resume takes it from the record")
			require.Empty(t, held.frames)
		})
	}
}

// A failover while a unit's row read back is confirmed: nothing of the row is taken (B162).
func TestAUnitsRowReadBeforeAFailoverIsNotTaken(t *testing.T) {
	t.Parallel()
	held := holdAVerdict(t)
	recordOf(held.dispatch, func() []model.Run { return nil }, func() []model.Assignment { return []model.Assignment{held.unit} })
	held.dispatch.hub.standbys = true // recordOf set another hub
	// The pause ends the leading period, and readUnitEnded waits no longer for a confirmation
	// that still runs: what it changes is looked at once it returned.
	confirmed := make(chan struct{})
	held.dispatch.hub.leader = confirming{confirm: func() error {
		defer close(confirmed)
		held.dispatch.Pause(true)
		assert.Empty(t, held.dispatch.Resumed(t.Context()))
		held.dispatch.Pause(false)
		return nil
	}}

	took := held.dispatch.readUnitEnded(held.leading(), *held.ended(), held.agent.key, held.unit.Fence)

	require.False(t, took)
	<-confirmed
	held.dispatch.mutex.Lock()
	defer held.dispatch.mutex.Unlock()
	require.Contains(t, held.dispatch.units, held.unit.ID)
	require.Empty(t, held.frames)
}

// The change feed waits for no confirmation: it follows the record for everybody (B162).
func TestAWithdrawnRunsConfirmationDoesNotHoldTheFeed(t *testing.T) {
	t.Parallel()
	told, returned := make(sentFrames, 4), make(chan struct{})
	dispatch, agent, _ := servingDispatch(t, told)
	running, ended := endedCommandRun(agent)
	require.True(t, dispatch.registerRun(running, agent.key))
	dispatch.hub.standbys = true
	dispatch.hub.leader = confirming{confirm: func() error {
		select {
		case <-returned:
			return nil
		case <-time.After(10 * time.Second): //nolint:forbidigo // a feed that waited here would never come back
			return database.ErrCommitUnconfirmed
		}
	}}

	dispatch.Withdraw(ended)
	close(returned)

	require.Eventually(t, func() bool { return len(told) > 0 }, 10*time.Second, 10*time.Millisecond)
}

// A welcome is decided under one hold, for the connection that asked: one that is its agent's no
// longer is told nothing.
func TestAWelcomeOfAConnectionGoneMeanwhileIsRefused(t *testing.T) {
	t.Parallel()
	told := make(sentFrames, 4)
	dispatch, agent, _ := servingDispatch(t, told)
	recordOf(dispatch, func() []model.Run { return nil }, func() []model.Assignment { return nil })
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, nil }
	dispatch.heldUnitsOf = func(context.Context, uuid.UUID) ([]model.Assignment, error) { return nil, nil }
	dispatch.hub.standbys = true
	dispatch.hub.leader = confirming{confirm: func() error {
		dispatch.Disconnected(agent.key, 2)
		return nil
	}}

	_, err := dispatch.Connected(t.Context(), agent.key, 2, model.AgentConnection{Scope: model.NewAgentScope(nil, nil), Session: uuid.New()}, told)

	require.ErrorIs(t, err, errNotConfirmed)
}
