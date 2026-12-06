package agent

import (
	"context"
	"sync"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// unpinBound bounds one unpin: it waits for the project's fetch turn, which another run's fetch may
// hold for its whole hold wait (B117).
const unpinBound = 2 * time.Minute

// Unpinner removes the pins of runs' objects in the background, in order, each once: no run waits
// for an unpin, neither its launch nor its slot (B92). A run's pin is removed once: after its
// checkout succeeded (QueueCheckedOut), else at its release (QueueReleased), which also removes it
// when the checkout's unpin failed. A pin it could not remove at the release (its bound ended, the
// agent stopped) stays until the next start's sweep (UnpinStale); a pin held a little longer only
// keeps its objects from a prune.
type Unpinner struct {
	objects hostshare.Objects
	emitter wideevent.Emitter

	mutex   sync.Mutex
	queued  []pinOf
	pending map[pinOf]bool
	// checkedOut are the pins a successful checkout queued, by how far their unpin is: as many as
	// runs execute at once, each gone once its run is released and its unpin ended.
	checkedOut map[pinOf]checkoutUnpin
	wake       chan struct{}
}

// checkoutUnpin is how far the unpin a checkout queued is.
type checkoutUnpin int

const (
	// unpinQueued: queued, not yet ended; the run is not released.
	unpinQueued checkoutUnpin = iota
	// unpinQueuedReleased: queued, not yet ended, and the run is released: a failure is unpinned
	// again, as the release would have.
	unpinQueuedReleased
	// unpinDone: removed; the release has nothing to do.
	unpinDone
)

// pinOf is one pin of one project's store.
type pinOf struct {
	project uuid.UUID
	pin     string
}

// NewUnpinner removes pins of objects; emitter, optional, says each unpin that failed.
func NewUnpinner(objects hostshare.Objects, emitter wideevent.Emitter) *Unpinner {
	return &Unpinner{objects: objects, emitter: emitter, pending: map[pinOf]bool{}, checkedOut: map[pinOf]checkoutUnpin{}, wake: make(chan struct{}, 1)}
}

// QueueCheckedOut asks for the removal of the pin of a run whose checkout succeeded, the workspace
// holding its tree, and returns at once; the run's release queues it again only if that unpin
// failed.
func (u *Unpinner) QueueCheckedOut(project uuid.UUID, pin string) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	key := pinOf{project: project, pin: pin}
	u.checkedOut[key] = unpinQueued
	u.queue(key)
}

// QueueReleased asks for the removal of a released run's pin and returns at once: what a failed
// fetch or a failed checkout left pinned, or what the checkout's unpin could not remove. A pin
// the checkout's unpin removed is not queued again; one whose unpin has not ended is queued again
// only if it fails.
func (u *Unpinner) QueueReleased(project uuid.UUID, pin string) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	key := pinOf{project: project, pin: pin}
	state, checkedOut := u.checkedOut[key]
	switch {
	case !checkedOut:
		u.queue(key)
	case state == unpinDone:
		delete(u.checkedOut, key)
	default:
		u.checkedOut[key] = unpinQueuedReleased
	}
}

// ended records how a pin's unpin ended: a checkout's unpin that failed is no longer the run's
// only one, and is queued again at once when the run was released meanwhile.
func (u *Unpinner) ended(key pinOf, err error) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	state, checkedOut := u.checkedOut[key]
	switch {
	case !checkedOut:
	case err == nil && state == unpinQueuedReleased:
		delete(u.checkedOut, key)
	case err == nil:
		u.checkedOut[key] = unpinDone
	default:
		delete(u.checkedOut, key) // the release, or this one now, removes it
		if state == unpinQueuedReleased {
			u.queue(key)
		}
	}
}

// queue queues the pin's removal under the mutex; a pin already queued is queued once.
func (u *Unpinner) queue(key pinOf) {
	if u.pending[key] {
		return
	}
	u.pending[key] = true
	u.queued = append(u.queued, key)
	select {
	case u.wake <- struct{}{}:
	default:
	}
}

// Run removes the queued pins until ctx, the agent's shutdown, ends.
func (u *Unpinner) Run(ctx context.Context) error {
	for {
		select {
		case <-u.wake:
		case <-ctx.Done():
			return ctx.Err()
		}
		for {
			u.mutex.Lock()
			if len(u.queued) == 0 {
				u.mutex.Unlock()
				break
			}
			next := u.queued[0]
			u.queued = u.queued[1:]
			delete(u.pending, next)
			u.mutex.Unlock()
			u.ended(next, u.unpin(ctx, next))
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
}

// unpin removes one pin within unpinBound, says a failure on a wide event and answers it.
func (u *Unpinner) unpin(ctx context.Context, next pinOf) error {
	bounded, cancel := context.WithTimeout(ctx, unpinBound)
	defer cancel()
	err := u.objects.Unpin(bounded, next.project, next.pin)
	if err == nil || u.emitter == nil {
		return err
	}
	we := wideevent.Begin(u.emitter, "agent.unpin")
	we.UUID("project.id", next.project).String("pin", next.pin).Bool("degraded", true).Failure(err)
	we.Emit()
	return err
}
