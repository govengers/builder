package service

import (
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Scheduler decides which queued run executes next (B71): at most Slots at once, the rest wait,
// oldest first. It is event-driven (B1): a run offered while a slot is free starts at once, and
// a run that is done frees its slot for the oldest one waiting. It knows nothing of the record;
// the Dispatcher offers it what the record says.
type Scheduler struct {
	slots   int
	start   func(run uuid.UUID)
	changed func()
	mutex   sync.Mutex
	running map[uuid.UUID]bool
	waiting []waitingRun
	blocked bool
	// paused holds every free slot while the server does not lead (B81), apart from blocked,
	// which a runtime that cannot list its leftovers sets and clears.
	paused bool
}

// waitingRun is a queued run without a slot, ordered by when it was queued.
type waitingRun struct {
	run      uuid.UUID
	queuedAt time.Time
	// The agents' dispatch routes by the run's project and image (agentroute.go): when it took the
	// run, and whether a free slot was passed over for the image. The Scheduler leaves them zero.
	project        uuid.UUID
	image          string
	offered        time.Time
	waitedForImage bool
	// notBefore is when a run whose planning failed is tried again; meanwhile younger runs pass it.
	notBefore time.Time
	// departure is the last end of a holder of its image the run waited anew for, departures how
	// many it did (imageWaitLimit).
	departure  time.Time
	departures int
}

// SchedulerOptions configures a Scheduler: Slots is the number of runs executing at once, Start
// is called once per run that got a slot and must not block; Changed, when set, after every
// change of the slots in use or of the runs waiting for one, outside the Scheduler's lock, and
// must not block either.
type SchedulerOptions struct {
	Slots   int
	Start   func(run uuid.UUID)
	Changed func()
}

// NewScheduler checks the options.
func NewScheduler(options *SchedulerOptions) (*Scheduler, error) {
	if options == nil || options.Slots < 1 || options.Start == nil {
		return nil, errors.New("scheduler: Options needs at least one slot and Start")
	}
	changed := options.Changed
	if changed == nil {
		changed = func() {}
	}
	return &Scheduler{slots: options.Slots, start: options.Start, changed: changed, running: map[uuid.UUID]bool{}}, nil
}

// Offer takes a queued run: it starts at once when a slot is free, else it waits for one. A run
// offered again while it waits or runs is taken once.
func (s *Scheduler) Offer(run uuid.UUID, queuedAt time.Time) {
	s.mutex.Lock()
	if s.running[run] || slices.ContainsFunc(s.waiting, func(waiting waitingRun) bool { return waiting.run == run }) {
		s.mutex.Unlock()
		return
	}
	if len(s.running) < s.slots && !s.held() {
		s.running[run] = true
		s.mutex.Unlock()
		s.changed()
		s.start(run)
		return
	}
	position, _ := slices.BinarySearchFunc(s.waiting, waitingRun{run: run, queuedAt: queuedAt}, compareWaiting)
	s.waiting = slices.Insert(s.waiting, position, waitingRun{run: run, queuedAt: queuedAt})
	s.mutex.Unlock()
	s.changed()
}

// Reserve takes a slot for something that is not a run but occupies the runtime: a leftover
// sandbox that could not be removed yet. Done frees it.
func (s *Scheduler) Reserve(holder uuid.UUID) {
	s.mutex.Lock()
	s.running[holder] = true
	s.mutex.Unlock()
	s.changed()
}

// Block holds every free slot while blocked, and on release starts the oldest waiting runs in
// the free slots.
func (s *Scheduler) Block(blocked bool) {
	s.mutex.Lock()
	s.blocked = blocked
	s.startWaiting()
}

// Pause holds every free slot while the server is paused (B81), and on release starts the oldest
// waiting runs in the free slots.
func (s *Scheduler) Pause(paused bool) {
	s.mutex.Lock()
	s.paused = paused
	s.startWaiting()
}

// held says whether the free slots are held; the caller holds the mutex.
func (s *Scheduler) held() bool { return s.blocked || s.paused }

// startWaiting starts the oldest waiting runs in the free slots unless they are held, and
// unlocks the mutex the caller holds before it calls Start.
func (s *Scheduler) startWaiting() {
	var starts []uuid.UUID
	for !s.held() && len(s.running) < s.slots && len(s.waiting) > 0 {
		next := s.waiting[0].run
		s.waiting = s.waiting[1:]
		s.running[next] = true
		starts = append(starts, next)
	}
	s.mutex.Unlock()
	if len(starts) > 0 {
		s.changed()
	}
	for _, run := range starts {
		s.start(run)
	}
}

// Done frees the slot of a run that ended and starts the oldest waiting run in it.
func (s *Scheduler) Done(run uuid.UUID) {
	s.mutex.Lock()
	if !s.running[run] {
		s.mutex.Unlock()
		return
	}
	delete(s.running, run)
	if len(s.waiting) == 0 || s.held() || len(s.running) >= s.slots {
		s.mutex.Unlock()
		s.changed()
		return
	}
	next := s.waiting[0].run
	s.waiting = s.waiting[1:]
	s.running[next] = true
	s.mutex.Unlock()
	s.changed()
	s.start(next)
}

// Withdraw forgets a waiting run that will not execute: it was cancelled.
func (s *Scheduler) Withdraw(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.waiting = slices.DeleteFunc(s.waiting, func(waiting waitingRun) bool { return waiting.run == run })
}

// Counts answers how many runs execute and how many wait for a slot.
func (s *Scheduler) Counts() (executing, waiting int) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.running), len(s.waiting)
}

// Slots is how many runs execute at once at most.
func (s *Scheduler) Slots() int { return s.slots }

func compareWaiting(left, right waitingRun) int {
	if order := left.queuedAt.Compare(right.queuedAt); order != 0 {
		return order
	}
	return slices.Compare(left.run[:], right.run[:])
}
