package service

import (
	"context"
	"sync"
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
// Scheduler sends the runs it starts to offered, every handled deadline goes to handled. With
// armed, the work of every lookup deadline it arms goes there for the test to fire, so no clock
// decides which comes first; without, the deadline runs on the host's timer after a millisecond,
// as in production.
func lookupDispatcher(t *testing.T, answers answerer, offered, handled chan uuid.UUID, armed chan func()) *Dispatcher {
	t.Helper()
	dispatcher := &Dispatcher{
		answers: answers, lookupDeadline: time.Millisecond, lookups: map[uuid.UUID]*lookup{}, offered: map[uuid.UUID]bool{},
		deadlineHandled: func(run uuid.UUID) { handled <- run },
	}
	if armed != nil {
		dispatcher.lookupDeadline = time.Hour
		dispatcher.lookupTimer = func(_ time.Duration, work func()) func() bool {
			var mutex sync.Mutex
			fired := false
			armed <- func() {
				mutex.Lock()
				fired = true
				mutex.Unlock()
				work()
			}
			return func() bool { // a real timer's stop: false once it fired
				mutex.Lock()
				defer mutex.Unlock()
				return !fired
			}
		}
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
	proceed, claims := make(chan struct{}), make(chan bool, 1)
	var proceeding sync.Once
	t.Cleanup(func() { proceeding.Do(func() { close(proceed) }) }) // a failed wait leaves no answer blocked
	run := queuedRun()
	dispatcher := lookupDispatcher(t, scriptedAnswerer(func(claim func() bool) bool {
		<-proceed
		claims <- claim()
		return false
	}), offered, handled, nil) // the host's timer: the answer waits until the test saw the offer

	dispatcher.offer(t.Context(), run)
	require.Equal(t, run.ID, received(t, handled, "the deadline's handling"), "the deadline came first")
	require.Equal(t, run.ID, received(t, offered, "the run's offer"), "the deadline offered the run")
	proceeding.Do(func() { close(proceed) })
	require.False(t, received(t, claims, "the answer's claim"), "the answer lost the decision")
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
			offered, handled, armed := make(chan uuid.UUID, 4), make(chan uuid.UUID, 4), make(chan func(), 1)
			claims, finish := make(chan bool, 1), make(chan struct{})
			var finishing sync.Once
			t.Cleanup(func() { finishing.Do(func() { close(finish) }) }) // a failed wait leaves no answer blocked
			run := queuedRun()
			dispatcher := lookupDispatcher(t, scriptedAnswerer(func(claim func() bool) bool {
				claims <- claim()
				<-finish
				return answered
			}), offered, handled, armed)

			dispatcher.offer(t.Context(), run)
			deadline := received(t, armed, "the lookup's deadline")
			require.True(t, received(t, claims, "the answer's claim"), "the answer claimed first")
			deadline() // while the answer runs
			require.Equal(t, run.ID, received(t, handled, "the deadline's handling"), "the deadline came while the answer ran")
			requireNoOffer(t, offered)
			finishing.Do(func() { close(finish) })
			dispatcher.work.Wait()
			if answered {
				requireNoOffer(t, offered)
				return
			}
			require.Equal(t, run.ID, received(t, offered, "the run's offer"))
			requireNoOffer(t, offered)
		})
	}
}

// received answers the next value of values, or fails the test after 30 s, naming what never
// came: a bare receive would wait for go test's -timeout. It repeats testapplication.Receive
// because testapplication imports this package: these internal tests cannot import it back.
func received[T any](t *testing.T, values <-chan T, what string) T {
	t.Helper()
	select {
	case value := <-values:
		return value
	case <-time.After(30 * time.Second):
		t.Fatalf("%s: nothing within 30 s", what)
		var none T
		return none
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
	dispatcher.toOffer = append(dispatcher.toOffer, offering{run: broken})
	func() {
		defer func() { require.NotNil(t, recover()) }()
		dispatcher.drainOffers()
	}()

	dispatcher.mutex.Lock()
	dispatcher.toOffer = append(dispatcher.toOffer, offering{run: next})
	dispatcher.mutex.Unlock()
	dispatcher.drainOffers()
	require.Equal(t, next.ID, <-offered)
}
