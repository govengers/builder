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
// for an unpin, neither its launch nor its slot (B92). A run's pin is queued once: after its
// checkout succeeded (QueueCheckedOut), else at its release (QueueReleased). A pin it could not remove (its bound ended,
// the agent stopped) stays until the next start's sweep (UnpinStale); a pin held a little longer
// only keeps its objects from a prune.
type Unpinner struct {
	objects hostshare.Objects
	emitter wideevent.Emitter

	mutex   sync.Mutex
	queued  []pinOf
	pending map[pinOf]bool
	// checkedOut are the pins a successful checkout queued, which their run's release then does
	// not queue again; as many as runs execute at once, each gone at its release.
	checkedOut map[pinOf]bool
	wake       chan struct{}
}

// pinOf is one pin of one project's store.
type pinOf struct {
	project uuid.UUID
	pin     string
}

// NewUnpinner removes pins of objects; emitter, optional, says each unpin that failed.
func NewUnpinner(objects hostshare.Objects, emitter wideevent.Emitter) *Unpinner {
	return &Unpinner{objects: objects, emitter: emitter, pending: map[pinOf]bool{}, checkedOut: map[pinOf]bool{}, wake: make(chan struct{}, 1)}
}

// QueueCheckedOut asks for the removal of the pin of a run whose checkout succeeded, the workspace
// holding its tree, and returns at once; the run's release then queues it no more.
func (u *Unpinner) QueueCheckedOut(project uuid.UUID, pin string) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	key := pinOf{project: project, pin: pin}
	u.checkedOut[key] = true
	u.queue(key)
}

// QueueReleased asks for the removal of a released run's pin and returns at once, unless its
// checkout queued it already: what a failed fetch or a failed checkout left pinned.
func (u *Unpinner) QueueReleased(project uuid.UUID, pin string) {
	u.mutex.Lock()
	defer u.mutex.Unlock()
	key := pinOf{project: project, pin: pin}
	if u.checkedOut[key] {
		delete(u.checkedOut, key)
		return
	}
	u.queue(key)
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
			u.unpin(ctx, next)
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}
	}
}

// unpin removes one pin within unpinBound and says a failure on a wide event.
func (u *Unpinner) unpin(ctx context.Context, next pinOf) {
	bounded, cancel := context.WithTimeout(ctx, unpinBound)
	defer cancel()
	err := u.objects.Unpin(bounded, next.project, next.pin)
	if err == nil || u.emitter == nil {
		return
	}
	we := wideevent.Begin(u.emitter, "agent.unpin")
	we.UUID("project.id", next.project).String("pin", next.pin).Bool("degraded", true).Failure(err)
	we.Emit()
}
