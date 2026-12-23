package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// runWorkers runs at most one worker per run at a time, for work decided from the record that may
// be asked for any number of times: a request while the worker runs makes it look once more.
type runWorkers struct {
	emitter wideevent.Emitter
	leader  Leadership
	// event names a run's unit of work, settle does it.
	event  string
	settle func(ctx context.Context, run uuid.UUID) error
	// final says which failures end a worker; nil for work that stays owed until it is done.
	final func(err error) bool
	mutex sync.Mutex
	// working are the runs a worker settles now; a value in one's channel: it was asked again
	// meanwhile.
	working map[uuid.UUID]chan struct{}
}

// submit asks for run to be settled, on a goroutine spawn starts. ctx is the server's.
func (w *runWorkers) submit(ctx context.Context, run uuid.UUID, spawn func(work func())) {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	if again, working := w.working[run]; working {
		select {
		case again <- struct{}{}:
		default: // asked again already
		}
		return
	}
	if w.working == nil {
		w.working = map[uuid.UUID]chan struct{}{}
	}
	w.working[run] = make(chan struct{}, 1)
	// spawn does not call back into the workers, so it may run under the lock
	spawn(func() { w.work(ctx, run) })
}

// again is heard when the run was asked for while its worker runs; nil without a worker.
func (w *runWorkers) again(run uuid.UUID) <-chan struct{} {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.working[run]
}

func (w *runWorkers) work(ctx context.Context, run uuid.UUID) {
	idle := false
	defer func() {
		if !idle { // a panic: the next submit starts another worker
			w.mutex.Lock()
			delete(w.working, run)
			w.mutex.Unlock()
		}
	}()
	for !idle {
		w.settleWithRetry(ctx, run)
		w.mutex.Lock()
		select {
		case <-w.working[run]:
			idle = ctx.Err() != nil
		default:
			idle = true
		}
		if idle {
			delete(w.working, run)
		}
		w.mutex.Unlock()
	}
}

// pendingError is a settle that found nothing to do yet: it is asked again on the backoff ladder,
// at once when the run is submitted again, and as soon as wake, if any, returns.
type pendingError struct {
	// wake blocks until what was waited for changed, or ctx ends.
	wake func(ctx context.Context)
}

func (p *pendingError) Error() string { return "nothing to do yet" }

// failureEvery is the least between two events of a worker that keeps failing.
const failureEvery = 30 * time.Second

// settleWithRetry settles a run, a unit of work of its own, again with backoff while the server
// lives; a paused server waits for its lead (B81). A signal only makes it look sooner, and after
// a failure leaves the ladder where it is. A failure that lasts says so meanwhile: at once, then
// at most every failureEvery.
func (w *runWorkers) settleWithRetry(ctx context.Context, run uuid.UUID) {
	we := w.begin(run)
	defer we.Emit()
	attempts, rung, failures := 0, 0, 0
	var err, first error
	var said time.Time
	for {
		attempts, rung = attempts+1, rung+1
		err = w.settleOnce(wideevent.NewContext(ctx, we), run)
		var pending *pendingError
		waits := errors.As(err, &pending)
		if err == nil || !waits && w.final != nil && w.final(err) {
			break
		}
		if !waits && ctx.Err() == nil {
			failures++
			first = cmp.Or(first, err)
			if time.Since(said) >= failureEvery {
				w.failing(run, failures, err)
				said = time.Now()
			}
		}
		if w.await(ctx, run, rung, pending) && waits {
			rung = 0
		}
		if ctx.Err() != nil {
			break
		}
	}
	we.Int("run.settle_attempts", attempts)
	if first != nil {
		we.Int("run.settle_failures", failures).Err("run.settle_first_error", first)
	}
	var pending *pendingError
	switch {
	case errors.As(err, &pending): // the server stops; the next leader takes it up
		we.Bool("run.settle_pending", true).Success()
	case err != nil:
		we.Failure(err)
	default:
		we.Success()
	}
}

// failing is the event of a worker that has not stopped trying.
func (w *runWorkers) failing(run uuid.UUID, failures int, err error) {
	we := w.begin(run)
	we.Int("run.settle_failures", failures).Failure(err)
	we.Emit()
}

// begin is a unit of work's event; uuid.Nil is work of no single run.
func (w *runWorkers) begin(run uuid.UUID) *wideevent.Event {
	we := wideevent.Begin(w.emitter, w.event)
	if run != uuid.Nil {
		we.UUID("run.id", run)
	}
	return we
}

// settleOnce is one look; its panic is a failure like any other (CON-001).
func (w *runWorkers) settleOnce(ctx context.Context, run uuid.UUID) (err error) {
	if err := awaitLeader(ctx, w.leader); err != nil {
		return err
	}
	fenced, release := fence(ctx, w.leader)
	defer release()
	defer recoverInto(&err)
	return w.settle(fenced, run)
}

// recoverInto makes a panic the deferring function's error.
func recoverInto(err *error) {
	if recovered := recover(); recovered != nil {
		*err = fmt.Errorf("panic: %v\n%s", recovered, debug.Stack())
	}
}

// await waits for the next attempt, the rung-th of the ladder, and answers whether a signal
// ended the wait before it.
func (w *runWorkers) await(ctx context.Context, run uuid.UUID, rung int, pending *pendingError) bool {
	var woke chan struct{}
	waiting, cancel := context.WithCancel(ctx)
	if pending != nil && pending.wake != nil {
		woke = make(chan struct{})
		go func() {
			defer close(woke)
			defer func() { _ = recover() }() // a panic only ends this wait (CON-001)
			pending.wake(waiting)
		}()
	}
	timer := time.NewTimer(retryBackoff(rung))
	defer timer.Stop()
	signalled, returned := false, false
	select {
	case <-ctx.Done():
	case <-timer.C:
	case <-w.again(run):
		signalled = true
	case <-woke:
		signalled, returned = true, true
	}
	cancel()
	if woke != nil && !returned {
		<-woke
	}
	return signalled
}
