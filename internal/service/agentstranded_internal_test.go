package service

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// strandedDispatch is a serving dispatch with an older agent and followers that waited their time.
func strandedDispatch(t *testing.T, followers int, end func(context.Context, uuid.UUID, string) (*model.Run, error)) *AgentDispatch {
	t.Helper()
	dispatch := &AgentDispatch{
		ctx: t.Context(), hub: &AgentHub{}, attemptTimeout: time.Second, imageWait: time.Minute, endErrored: end,
		emitter: wideevent.EmitterFunc(func(*wideevent.Event) {}), agents: map[uuid.UUID]*dispatchedAgent{uuid.New(): {}},
	}
	for range followers {
		dispatch.queue.add(waitingRun{run: uuid.New(), follows: true, strandedSince: time.Now().Add(-time.Minute)})
	}
	return dispatch
}

// The ends are written one after the other, however many runs are due, and a failed one is tried by
// the next pass, not at once.
func TestAPassEndsStrandedRunsOneAfterTheOtherAndTriesAFailedOneNextTime(t *testing.T) {
	t.Parallel()
	var writing, most, writes atomic.Int64
	var broken atomic.Bool
	broken.Store(true)
	dispatch := strandedDispatch(t, 64, func(context.Context, uuid.UUID, string) (*model.Run, error) {
		most.Store(max(most.Load(), writing.Add(1)))
		defer writing.Add(-1)
		writes.Add(1)
		if broken.Load() {
			return nil, errors.New("the record is away")
		}
		return &model.Run{}, nil
	})

	dispatch.endStrandedRuns(t.Context())

	require.EqualValues(t, 64, writes.Load(), "one try each")
	require.EqualValues(t, 1, most.Load())
	require.Len(t, dispatch.queue.waiting, 64)

	broken.Store(false)
	dispatch.endStrandedRuns(t.Context())

	require.Empty(t, dispatch.queue.waiting)
}

// A run whose time was up is not ended once an agent that can take it is there, and its time
// starts anew should that agent go again.
func TestARunIsNotEndedOnceAnAgentCanTakeIt(t *testing.T) {
	t.Parallel()
	var ended []uuid.UUID
	dispatch := strandedDispatch(t, 1, func(_ context.Context, id uuid.UUID, _ string) (*model.Run, error) {
		ended = append(ended, id)
		return &model.Run{}, nil
	})
	current := uuid.New()
	dispatch.agents[current] = &dispatchedAgent{partFiles: true}

	dispatch.endStranded(t.Context(), dispatch.queue.waiting[0].run)
	dispatch.endStrandedRuns(t.Context())
	delete(dispatch.agents, current)
	dispatch.endStrandedRuns(t.Context())

	require.Empty(t, ended)
	require.Len(t, dispatch.queue.waiting, 1)
}

// A capable agent that came and went between two passes starts the wait anew: its connection does,
// whether a pass saw it or not.
func TestAnAgentsConnectionStartsTheWaitAnew(t *testing.T) {
	t.Parallel()
	var ended []uuid.UUID
	dispatch, older, _ := servingDispatch(t, &recordingConnection{})
	dispatch.imageWait = time.Minute
	dispatch.endErrored = func(_ context.Context, id uuid.UUID, _ string) (*model.Run, error) {
		ended = append(ended, id)
		return &model.Run{}, nil
	}
	// the rest of the welcome is not this test's: its read of the agent's runs fails
	dispatch.runningOf = func(context.Context, uuid.UUID) ([]model.Run, error) { return nil, errors.New("the record is away") }
	dispatch.queue.add(waitingRun{run: uuid.New(), follows: true, strandedSince: time.Now().Add(-time.Hour)})
	current := uuid.New()

	_, err := dispatch.Connected(t.Context(), current, 1, model.AgentConnection{PartFiles: true, Capacity: 1}, &recordingConnection{})
	require.ErrorContains(t, err, "the record is away")
	delete(dispatch.agents, current) // gone again, the older one is left
	require.Contains(t, dispatch.agents, older.key)
	dispatch.pass(t.Context())

	require.Empty(t, ended)
	require.Len(t, dispatch.queue.waiting, 1)
}

// A panic in a pass is reported, leaves the mutex free and the next pass goes on.
func TestAPanicEndsOnlyItsPass(t *testing.T) {
	t.Parallel()
	var writes int
	var reported []*wideevent.Event
	dispatch := strandedDispatch(t, 2, func(context.Context, uuid.UUID, string) (*model.Run, error) {
		if writes++; writes == 1 {
			panic("the record")
		}
		return &model.Run{}, nil
	})
	dispatch.emitter = wideevent.EmitterFunc(func(event *wideevent.Event) { reported = append(reported, event) })

	dispatch.pass(t.Context())
	dispatch.pass(t.Context())

	require.Empty(t, dispatch.queue.waiting)
	require.NotEmpty(t, reported)
}

// A run handed to an assignment's write had an agent for it: should the write fail, it waits anew.
func TestARunHandedToAWriteWaitsAnewWhenItComesBack(t *testing.T) {
	t.Parallel()
	dispatch, agent, _ := servingDispatch(t, &recordingConnection{})
	agent.partFiles, agent.runs, agent.free = true, 1, 1
	dispatch.queue.add(waitingRun{run: uuid.New(), follows: true, strandedSince: time.Now().Add(-time.Hour), offered: time.Now()})

	dispatch.mutex.Lock()
	require.Equal(t, 1, dispatch.assignAtMost(1))
	dispatch.paused = true // the write finds its period over and the run waits again
	dispatch.mutex.Unlock()

	require.Eventually(t, func() bool {
		dispatch.mutex.Lock()
		defer dispatch.mutex.Unlock()
		return len(dispatch.queue.waiting) == 1 && dispatch.queue.waiting[0].strandedSince.IsZero()
	}, 10*time.Second, 5*time.Millisecond)
}
