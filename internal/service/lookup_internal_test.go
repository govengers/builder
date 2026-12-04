package service

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// scriptedAnswerer is an answerer whose Answer runs the test's script.
type scriptedAnswerer func(claim func() bool) bool

func (s scriptedAnswerer) Answer(_ context.Context, _ model.Run, claim func() bool) bool {
	return s(claim)
}

// lookupDispatcher is the part of a Dispatcher that looks up answers and offers runs: its
// Scheduler sends the runs it starts to offered, and every handled deadline goes to handled.
func lookupDispatcher(t *testing.T, answers answerer, offered, handled chan uuid.UUID) *Dispatcher {
	t.Helper()
	dispatcher := &Dispatcher{
		answers: answers, lookupDeadline: 20 * time.Millisecond, lookups: map[uuid.UUID]*lookup{}, offered: map[uuid.UUID]bool{},
		deadlineHandled: func(run uuid.UUID) { handled <- run },
	}
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: 4, Start: func(run uuid.UUID) { offered <- run }})
	require.NoError(t, err)
	dispatcher.agents = &localAgents{scheduler: scheduler, executions: &ExecutionService{unreadable: map[uuid.UUID]error{}}}
	return dispatcher
}

func queuedRun() model.Run {
	now := time.Now()
	return model.Run{ID: uuid.Must(uuid.NewV7()), State: model.RunStateQueued, QueuedAt: &now}
}

// requireNoOffer fails when the Dispatcher offered a run (once its work ended).
func requireNoOffer(t *testing.T, offered chan uuid.UUID) {
	t.Helper()
	select {
	case run := <-offered:
		t.Fatalf("run %s offered", run)
	default:
	}
}

// Each run is decided once (B74). The deadline that comes first gives it to the executor; the
// answer that comes after loses the decision and does not move it.
func TestADeadlineThatComesFirstGivesTheRunToTheExecutor(t *testing.T) {
	t.Parallel()
	offered, handled := make(chan uuid.UUID, 4), make(chan uuid.UUID, 4)
	won := make(chan bool, 1)
	run := queuedRun()
	dispatcher := lookupDispatcher(t, scriptedAnswerer(func(claim func() bool) bool {
		require.Equal(t, run.ID, <-handled, "the deadline came first")
		won <- claim()
		return false
	}), offered, handled)

	dispatcher.offer(t.Context(), run)
	require.Equal(t, run.ID, <-offered, "the deadline offered the run")
	require.False(t, <-won, "the answer lost the decision")
	dispatcher.work.Wait()
	requireNoOffer(t, offered)
}

// An answer claimed first is waited for: its deadline does nothing, and the run is offered only
// when the answer changed nothing.
func TestAnAnswerClaimedFirstIsWaitedFor(t *testing.T) {
	t.Parallel()
	for name, answered := range map[string]bool{"answered": true, "changed nothing": false} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			offered, handled := make(chan uuid.UUID, 4), make(chan uuid.UUID, 4)
			run := queuedRun()
			dispatcher := lookupDispatcher(t, scriptedAnswerer(func(claim func() bool) bool {
				require.True(t, claim())
				require.Equal(t, run.ID, <-handled, "the deadline came while the answer ran")
				requireNoOffer(t, offered)
				return answered
			}), offered, handled)

			dispatcher.offer(t.Context(), run)
			dispatcher.work.Wait()
			if answered {
				requireNoOffer(t, offered)
				return
			}
			require.Equal(t, run.ID, <-offered)
			requireNoOffer(t, offered)
		})
	}
}

// A panic in an offer ends that drain, not the draining: the next release is offered.
func TestAPanicInAnOfferLeavesTheNextDrainToItsCaller(t *testing.T) {
	t.Parallel()
	offered := make(chan uuid.UUID, 4)
	first := true
	dispatcher := &Dispatcher{lookups: map[uuid.UUID]*lookup{}, offered: map[uuid.UUID]bool{}}
	scheduler, err := NewScheduler(&SchedulerOptions{Slots: 4, Start: func(run uuid.UUID) {
		if first {
			first = false
			panic("the scheduler's start broke")
		}
		offered <- run
	}})
	require.NoError(t, err)
	dispatcher.agents = &localAgents{scheduler: scheduler, executions: &ExecutionService{unreadable: map[uuid.UUID]error{}}}
	broken, next := queuedRun(), queuedRun()
	dispatcher.toOffer = append(dispatcher.toOffer, broken)
	func() {
		defer func() { require.NotNil(t, recover()) }()
		dispatcher.drainOffers()
	}()

	dispatcher.mutex.Lock()
	dispatcher.toOffer = append(dispatcher.toOffer, next)
	dispatcher.mutex.Unlock()
	dispatcher.drainOffers()
	require.Equal(t, next.ID, <-offered)
}
