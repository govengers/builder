package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/execute"
)

const (
	// roomInterval is how often the agent looks at its disk's free space.
	roomInterval = 30 * time.Second
	// roomPassBound bounds one cleanup, roomListBound its listing, so a slow disk leaves time to
	// remove what the listing found.
	roomPassBound = 10 * time.Minute
	roomListBound = 5 * time.Minute
	// failuresSaid bounds the failures an event of a cleanup names; it counts all.
	failuresSaid = 10
)

// unusedSpace is what the agent has on its disk and can do without (Executions).
type unusedSpace interface {
	// RemoveInterrupted removes what interrupted removals left.
	RemoveInterrupted(ctx context.Context) error
	// Unused lists what may go piece by piece, unused for an hour, or with whole everything nothing
	// uses now, each whole, which needs no measuring.
	Unused(ctx context.Context, whole bool) (execute.Unused, error)
}

// roomKeeper gives way on a full disk and bounds the agent's caches (B172), in two tasks.
//
// look reads the free space every roomInterval and nothing else, so nothing holds it up. It alone
// says whether the agent has room: under low bytes free (DISK_LOW_GIBIBYTES) it takes no new run and
// pulls nothing, until a tenth above low is free, so a free space close to the mark does not flap.
//
// clean removes, one pass at a time, from one list of what nothing uses, the longest unused first.
// After each removal it asks anew what still has to go: while the agent has no room, up to the
// tenth above low; with maximum above 0 (CACHE_TOTAL_MAXIMUM_GIBIBYTES), until what is left of the
// list is within it. Under floor (DISK_FLOOR_GIBIBYTES) the list is of everything nothing uses,
// however shortly, and each goes whole. What a run uses is on no list and in no sum.
//
// The volume may be shared: where a pass found nothing more to take, the next that has to measure
// the caches comes after execute.CacheBoundInterval. Nothing is removed before cleaned is closed:
// what an earlier process's sandboxes mount is on no record.
type roomKeeper struct {
	low, floor, maximum int64
	free                func() (int64, error)
	space               unusedSpace
	// say tells the machine whether the agent has no room; back, optional, is called when it has
	// room again.
	say     func(noRoom bool)
	back    func()
	emitter wideevent.Emitter
	cleaned <-chan struct{}

	noRoom atomic.Bool
	wake   chan struct{}
	// measuring ends the pass that measures the caches now, nil for none: the floor waits for none.
	mutex     sync.Mutex
	measuring context.CancelFunc

	// bounded and exhausted are clean's own: when a pass last kept maximum, and when one last found
	// too little to take for the free space.
	bounded   time.Time
	exhausted time.Time
}

// full says whether the agent is short of disk space.
func (k *roomKeeper) full() bool { return k.noRoom.Load() }

// release is the free space from which the agent takes runs again.
func (k *roomKeeper) release() int64 { return k.low + k.low/10 }

// watch looks at the free space every roomInterval until ctx ends.
func (k *roomKeeper) watch(ctx context.Context) error {
	ticker := time.NewTicker(roomInterval)
	defer ticker.Stop()
	for {
		k.look()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// look reads the free space once, says a change and wakes clean. It removes nothing.
func (k *roomKeeper) look() {
	defer func() {
		select {
		case k.wake <- struct{}{}:
		default:
		}
	}()
	if k.low == 0 {
		return
	}
	free, err := k.free()
	if err != nil {
		k.report(roomEvent{err: err})
		return
	}
	if free < k.floor {
		k.stopMeasuring()
	}
	noRoom := free < k.low || k.full() && free < k.release()
	if noRoom == k.full() {
		return
	}
	k.noRoom.Store(noRoom)
	k.say(noRoom)
	if !noRoom && k.back != nil {
		k.back()
	}
	k.report(roomEvent{free: free})
}

// clean makes a pass at every look that finds one due, until ctx ends.
func (k *roomKeeper) clean(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-k.cleaned:
	}
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-k.wake:
			k.pass(ctx)
		}
	}
}

// pass is one cleanup, if one is due.
func (k *roomKeeper) pass(ctx context.Context) {
	whole, due, err := k.due()
	if err != nil {
		k.report(roomEvent{err: err})
		return
	}
	if !due {
		return
	}
	working, cancel := context.WithTimeout(ctx, roomPassBound)
	defer cancel()
	if !whole {
		k.measure(cancel)
		defer k.measure(nil)
	}
	event := roomEvent{whole: whole}
	// a pass that did not come to its end leaves the times as they are: the next look tries again
	if err := k.remove(working, whole, &event); err != nil {
		event.err = err
		if ctx.Err() == nil && errors.Is(err, context.Canceled) {
			event.err = nil // the floor ended it: what follows takes everything unused
		}
	}
	event.free, _ = k.freeNow() // said beside the pass's own failures alone
	if event.removed > 0 || event.failed > 0 || event.err != nil {
		k.report(event)
	}
}

// due says whether a pass has something to do, and whether it is one under the floor. That one
// measures nothing, so it comes at every look.
func (k *roomKeeper) due() (whole, due bool, err error) {
	if k.full() && k.floor > 0 {
		free, err := k.free()
		if err != nil || free < k.floor {
			return true, err == nil, err
		}
	}
	pressed := k.full() && time.Since(k.exhausted) >= execute.CacheBoundInterval
	return false, pressed || k.maximum > 0 && time.Since(k.bounded) >= execute.CacheBoundInterval, nil
}

// remove lists what may go and removes the longest unused of it until nothing has to go any more
// or the list ends. What it cannot read or remove is counted in event and passed over.
func (k *roomKeeper) remove(ctx context.Context, whole bool, event *roomEvent) error {
	if err := k.space.RemoveInterrupted(ctx); err != nil && ctx.Err() == nil {
		event.passOver(err)
	}
	list, cut := k.list(ctx, whole, event)
	// the maximum is one of all there is: of a part of the listing nobody knows the sum
	if err := errors.Join(cut, k.take(ctx, list, k.maximum > 0 && !whole && cut == nil, event)); err != nil {
		return err
	}
	if whole {
		return nil
	}
	short, err := k.short()
	if err != nil {
		return err
	}
	if short {
		k.exhausted = time.Now()
	}
	k.bounded = time.Now()
	return nil
}

// take removes the things of list, in its order, until neither the free space nor, where bounded,
// the maximum asks for more.
func (k *roomKeeper) take(ctx context.Context, list []execute.Removable, bounded bool, event *roomEvent) error {
	var left int64
	for _, removable := range list {
		left += removable.Bytes()
	}
	for _, removable := range list {
		if err := ctx.Err(); err != nil {
			return err
		}
		short, err := k.short()
		if err != nil {
			return err
		}
		if !short && (!bounded || left <= k.maximum) {
			return nil
		}
		removed, err := removable.Remove(ctx)
		if err != nil && ctx.Err() == nil {
			event.passOver(err)
		}
		if removed {
			event.removed++
		}
		left -= removable.Bytes() // gone, or taken by a run or stuck: then it cannot go and does not count
	}
	return nil
}

// list is what may go, the longest unused first; what it has also with an error, which says that
// the listing was cut short.
func (k *roomKeeper) list(ctx context.Context, whole bool, event *roomEvent) ([]execute.Removable, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	listing, cancel := context.WithTimeout(ctx, roomListBound)
	defer cancel()
	unused, cut := k.space.Unused(listing, whole)
	event.passOver(unused.Unreadable...)
	slices.SortStableFunc(unused.Removables, func(left, right execute.Removable) int { return left.Used().Compare(right.Used()) })
	return unused.Removables, cut
}

// short says whether the free space, read anew, still has to grow for the agent to have room.
func (k *roomKeeper) short() (bool, error) {
	if !k.full() {
		return false, nil
	}
	free, err := k.free()
	return err == nil && free < k.release(), err
}

// freeNow is the free space for an event, 0 without a mark, which watches none.
func (k *roomKeeper) freeNow() (int64, error) {
	if k.low == 0 {
		return 0, nil
	}
	return k.free()
}

// measure notes how the pass that measures the caches is ended, nil once it ended.
func (k *roomKeeper) measure(end context.CancelFunc) {
	k.mutex.Lock()
	defer k.mutex.Unlock()
	k.measuring = end
}

func (k *roomKeeper) stopMeasuring() {
	k.mutex.Lock()
	defer k.mutex.Unlock()
	if k.measuring != nil {
		k.measuring()
	}
}

// roomEvent is what a look or a pass says: the free space, what the pass removed and what it
// passed over, of which it names the first.
type roomEvent struct {
	free    int64
	whole   bool
	removed int
	failed  int
	said    []error
	err     error
}

func (e *roomEvent) passOver(failures ...error) {
	e.failed += len(failures)
	e.said = append(e.said, failures[:min(len(failures), failuresSaid-len(e.said))]...)
}

func (k *roomKeeper) report(said roomEvent) {
	we := wideevent.Begin(k.emitter, "agent.room")
	defer we.Emit()
	we.Int64("agent.room.free_bytes", said.free).Bool("agent.room.no_room", k.full()).Bool("agent.room.under_floor", said.whole)
	we.Int("agent.room.removed", said.removed).Int("agent.room.passed_over", said.failed)
	if err := errors.Join(append(said.said, said.err)...); err != nil {
		we.Bool("degraded", true).Failure(fmt.Errorf("give way on the disk: %w", err))
		return
	}
	we.Success()
}
