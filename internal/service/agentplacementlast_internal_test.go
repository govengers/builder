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

// newWalk is a dispatch whose one agent has the free slots, and whose writes stay in flight for as
// long as the test looks. reached hears of each write: a test waits for it before it ends, so that the
// write is past its look at the leadership.
func newWalk(t *testing.T, free int) (dispatch *AgentDispatch, agent *dispatchedAgent, reached <-chan struct{}) {
	t.Helper()
	dispatch, agent = newDispatchOf(t, &recordingConnection{})
	agent.runs, agent.free = 8, free
	dispatch.hub.pool = newAgentPool(nil, time.Hour)
	dispatch.ctx, dispatch.emitter = t.Context(), wideevent.EmitterFunc(func(*wideevent.Event) {})
	writes, over := make(chan struct{}, 1), make(chan struct{})
	t.Cleanup(func() { close(over) })
	dispatch.takeRun = func(context.Context, uuid.UUID, AgentTake) (*model.Run, error) {
		writes <- struct{}{}
		<-over
		runtime.Goexit()
		panic("unreachable")
	}
	return dispatch, agent, writes
}

// The one free slot goes to a part that others need before work that goes last and was queued
// earlier (B155, B174). A needed part of a run that goes last is behind other work like the rest of
// its run.
func TestTheLastFreeSlotAndTheNeededPartsOfWorkThatGoesLast(t *testing.T) {
	t.Parallel()
	earlier, later := time.Now().Add(-time.Minute), time.Now()
	for _, testCase := range []struct {
		name          string
		first, second waitingRun
	}{
		{"a needed part before earlier work that goes last", waitingRun{yields: true, queuedAt: earlier}, waitingRun{prepares: true, queuedAt: later}},
		{"a needed part that goes last behind later work", waitingRun{prepares: true, yields: true, queuedAt: earlier}, waitingRun{queuedAt: later}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			dispatch, _, reached := newWalk(t, 1)
			testCase.first.run, testCase.second.run = uuid.New(), uuid.New()
			testCase.first.offered, testCase.second.offered = time.Now(), time.Now()

			dispatch.mutex.Lock()
			dispatch.queue.add(testCase.first)
			dispatch.queue.add(testCase.second)

			taken := dispatch.assignGranted(nil)
			_, written := dispatch.writing[testCase.second.run]
			dispatch.mutex.Unlock()
			<-reached
			require.Equal(t, 1, taken)
			require.True(t, written)
		})
	}
}

// The writing entry of a needed part of a run that goes last counts for both rules: the agent is
// busier by its places for every other run, and its project executes one more run that goes last.
func TestANeededPartThatGoesLastCountsForBothRulesWhileItIsWritten(t *testing.T) {
	t.Parallel()
	dispatch, agent, reached := newWalk(t, 8)
	project := uuid.New()

	dispatch.mutex.Lock()
	dispatch.queue.add(waitingRun{run: uuid.New(), project: project, prepares: true, yields: true, offered: time.Now()})
	taken, apart, yielding := dispatch.assignGranted(nil), dispatch.placesApart(), dispatch.yieldingByProject()
	dispatch.mutex.Unlock()
	<-reached

	require.Equal(t, 1, taken)
	require.Equal(t, map[uuid.UUID]int{agent.key: neededPlaces}, apart)
	require.Equal(t, map[uuid.UUID]int{project: 1}, yielding)
}

// The record says which runs go last, so an assignment a server registers from it, at its start or
// after a takeover, counts as one, until it is dropped.
func TestAnAssignmentTakenFromTheRecordCountsAsGoingLast(t *testing.T) {
	t.Parallel()
	dispatch, agent := newDispatchOf(t, &recordingConnection{})
	run := model.Run{ID: uuid.New(), ProjectID: uuid.New(), Last: true, AgentID: &agent.key, Assignment: &model.Assignment{Session: agent.session, Fence: 1}}

	dispatch.mutex.Lock()
	defer dispatch.mutex.Unlock()
	require.True(t, dispatch.registerRun(run, agent.key))
	require.Equal(t, map[uuid.UUID]int{run.ProjectID: 1}, dispatch.yieldingByProject())

	dispatch.drop(run.ID)
	require.Empty(t, dispatch.yieldingByProject())
}
