package service

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/leadership"
	"github.com/govengers/builder/internal/model"
)

// switchedLeadership leads when active is true.
type switchedLeadership struct{ active atomic.Bool }

func (l *switchedLeadership) Available() error {
	if l.active.Load() {
		return nil
	}
	return leadership.ErrNotLeading
}
func (*switchedLeadership) Epoch() int64                  { return 1 }
func (*switchedLeadership) Confirm(context.Context) error { return nil }
func (*switchedLeadership) FenceContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithCancel(ctx)
}

// drainingDispatch is a dispatch that serves, with one draining agent that holds holding runs, all
// delivered on its connection; events takes the wide events.
func drainingDispatch(t *testing.T, leader AgentLeadership, holding int) (*AgentDispatch, *recordingConnection, chan map[string]any) {
	t.Helper()
	connection := &recordingConnection{}
	dispatch, agent := newDispatchOf(t, connection)
	agent.draining, agent.welcomed = true, true
	running := make([]model.Run, holding)
	for index := range running {
		running[index] = model.Run{ID: uuid.New(), Assignment: &model.Assignment{Fence: 1}}
		agent.delivered[running[index].ID] = 1
	}
	events := make(chan map[string]any, 16)
	dispatch.emitter = wideevent.EmitterFunc(func(we *wideevent.Event) { events <- we.FieldsMap() })
	dispatch.ctx, dispatch.attemptTimeout = t.Context(), time.Minute
	dispatch.hub = &AgentHub{leader: leader}
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return slices.Clone(running), nil }
	return dispatch, connection, events
}

// confirmAndWait asks for the drain's answer and waits for the end of the look it started.
func confirmAndWait(t *testing.T, dispatch *AgentDispatch, events chan map[string]any) map[string]any {
	t.Helper()
	dispatch.confirmAllDrained()
	select {
	case event := <-events:
		return event
	case <-time.After(10 * time.Second):
		t.Fatal("no look at the record ended")
		return nil
	}
}

// A read that comes back full may not be all the agent holds: it is not answered `drained`, and the
// event says why (B153).
func TestADrainOfMoreRunsThanOneReadAnswersIsNotConfirmed(t *testing.T) {
	t.Parallel()
	leader := &switchedLeadership{}
	leader.active.Store(true)
	dispatch, connection, events := drainingDispatch(t, leader, model.RunningOfAgentMaximum)

	event := confirmAndWait(t, dispatch, events)

	require.Empty(t, connection.frames)
	require.Equal(t, true, event["degraded"])
	require.Contains(t, fmt.Sprint(event["agent"]), "more than one read")

	dispatch, connection, events = drainingDispatch(t, leader, model.RunningOfAgentMaximum-1)
	confirmAndWait(t, dispatch, events)
	require.Equal(t, []any{protocol.Drained{Type: protocol.TypeDrained}}, connection.frames)
}

// The dispatch resumes before the server leads again: nothing is answered `drained` in between, and
// becoming the leader answers what waited (B81, B153).
func TestADrainIsConfirmedOnlyWhileTheServerLeads(t *testing.T) {
	t.Parallel()
	leader := &switchedLeadership{}
	dispatch, connection, events := drainingDispatch(t, leader, 0)
	dispatch.paused = true

	dispatch.Pause(false) // the resume's end; the leadership is not active yet

	dispatch.mutex.Lock()
	for _, agent := range dispatch.agents {
		require.False(t, agent.confirming, "nothing reads for an answer")
	}
	dispatch.mutex.Unlock()
	require.Empty(t, connection.frames)

	leader.active.Store(true)
	dispatch.Leading()
	<-events
	require.Equal(t, []any{protocol.Drained{Type: protocol.TypeDrained}}, connection.frames)
}

// lostWhileSending leads until it is asked while the agent's send lock is held, and never after: a
// leadership that was lost between the look at the record and the write of the frame.
type lostWhileSending struct {
	switchedLeadership
	sending *sync.Mutex
	lost    atomic.Bool
}

func (l *lostWhileSending) Available() error {
	if !l.lost.Load() && l.sending.TryLock() {
		l.sending.Unlock()
		return nil
	}
	l.lost.Store(true)
	return leadership.ErrNotLeading
}

// The leadership is looked at once more when the frame has its turn to be sent (B81, B153).
func TestADrainedIsNotWrittenByAServerThatLostTheLeadershipWhileItWaitedToSend(t *testing.T) {
	t.Parallel()
	leader := &lostWhileSending{}
	dispatch, connection, events := drainingDispatch(t, leader, 0)
	for _, agent := range dispatch.agents {
		leader.sending = &agent.sending
	}

	confirmAndWait(t, dispatch, events)

	require.Empty(t, connection.frames)
}

// Nothing is queued behind a welcome: a draining agent is told only once its welcome went out, by a
// server that still leads then (B153).
func TestADrainIsNotAnsweredBeforeTheWelcomeWentOut(t *testing.T) {
	t.Parallel()
	leader := &switchedLeadership{}
	leader.active.Store(true)
	dispatch, connection, events := drainingDispatch(t, leader, 0)
	var agent *dispatchedAgent
	for _, connected := range dispatch.agents {
		agent = connected
	}
	agent.opened, agent.welcomed = false, false

	dispatch.confirmAllDrained()
	dispatch.mutex.Lock()
	require.False(t, agent.confirming || agent.confirmed, "nothing reads for an answer before the welcome")
	dispatch.mutex.Unlock()
	leader.active.Store(false) // lost before the welcome is through
	dispatch.welcomeSent(agent)
	require.Empty(t, connection.frames)

	leader.active.Store(true)
	dispatch.Leading()
	<-events
	require.Equal(t, []any{protocol.Drained{Type: protocol.TypeDrained}}, connection.frames)
}
