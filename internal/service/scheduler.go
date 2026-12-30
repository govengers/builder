package service

import (
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Scheduler decides which queued run executes next (B71): at most Slots at once, the rest wait
// for their turn (turns, B139). It is event-driven (B1): a run offered while a slot is free starts at once, and
// a run that is done frees its slot for the oldest one waiting. It knows nothing of the record;
// the Dispatcher offers it what the record says.
type Scheduler struct {
	slots   int
	start   func(run uuid.UUID)
	changed func()
	mutex   sync.Mutex
	running map[uuid.UUID]uuid.UUID // the slots' holders, each with its project
	queue   turns
	// idle is the look of the walk under way for work that goes last, nil outside one.
	idle *idle
	// period counts the calls of Pause: a look read across one is dropped.
	period uint64
	// yielding are the slots' holders that go last (B174).
	yielding map[uuid.UUID]bool
	blocked  bool
	// paused holds every free slot while the server does not lead (B81), apart from blocked,
	// which a runtime that cannot list its leftovers sets and clears.
	paused bool
	// holding holds them while the waiting runs are not all offered yet (B139).
	holding bool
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
	return &Scheduler{slots: options.Slots, start: options.Start, changed: changed, running: map[uuid.UUID]uuid.UUID{}, yielding: map[uuid.UUID]bool{}}, nil
}

// Offer takes a queued run of a project: it starts at once when a slot is free and it has a turn,
// else it waits. A run offered again while it waits or runs is taken once.
func (s *Scheduler) Offer(run, project uuid.UUID, queuedAt time.Time) {
	s.offer(waitingRun{run: run, project: project, queuedAt: queuedAt})
}

func (s *Scheduler) offer(offered waitingRun) {
	s.mutex.Lock()
	if _, running := s.running[offered.run]; running || s.queue.has(offered.run) {
		s.mutex.Unlock()
		return
	}
	s.queue.add(offered)
	s.startWaiting(true)
}

// reddened puts the waiting parts of the split run behind all other waiting runs (B139).
func (s *Scheduler) reddened(split uuid.UUID, redAt time.Time) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.queue.reddened(split, redAt)
}

// Limit sets the most runs of each project executing at once, none for a project without an
// entry, and starts the runs that have a turn now. Lowering it stops nothing that executes.
func (s *Scheduler) Limit(limits map[uuid.UUID]int) {
	s.mutex.Lock()
	s.queue.limits = limits
	s.startWaiting(false)
}

// Reserve takes a slot for something that is not a run but occupies the runtime: a leftover
// sandbox that could not be removed yet. Done frees it.
func (s *Scheduler) Reserve(holder uuid.UUID) {
	s.mutex.Lock()
	s.running[holder] = uuid.Nil
	s.mutex.Unlock()
	s.changed()
}

// Block holds every free slot while blocked, and on release starts the waiting runs whose turn it
// is.
func (s *Scheduler) Block(blocked bool) {
	s.mutex.Lock()
	s.blocked = blocked
	s.startWaiting(false)
}

// Pause holds every free slot while the server is paused (B81), and on release starts the waiting
// runs whose turn it is.
func (s *Scheduler) Pause(paused bool) {
	s.mutex.Lock()
	s.period++
	s.paused = paused
	s.startWaiting(false)
}

// Hold holds every free slot while the runs that wait are not all offered yet, and on release
// starts those whose turn it is among all of them (B139).
func (s *Scheduler) Hold(held bool) {
	s.mutex.Lock()
	s.holding = held
	s.startWaiting(false)
}

// held says whether the free slots are held; the caller holds the mutex.
func (s *Scheduler) held() bool { return s.blocked || s.paused || s.holding }

// lastWaits says whether a run that goes last waits and may be looked for, not while paused, and
// the leading period it is asked in.
func (s *Scheduler) lastWaits() (waits bool, period uint64) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return !s.paused && slices.ContainsFunc(s.queue.waiting, func(run waitingRun) bool { return run.yields }), s.period
}

// startLast is a walk of a look, which may start runs that go last once no other waits, unless the
// look turned old or was read before a pause.
func (s *Scheduler) startLast(look *idle) {
	s.mutex.Lock()
	if look.fresh() && look.period == s.period {
		s.idle = look
	}
	s.startWaiting(false) // unlocks
}

// startWaiting starts the runs whose turn it is in the free slots unless they are held, and
// unlocks the mutex the caller holds before it calls Changed, which it does when changed says the
// caller changed something or a run starts, and Start.
func (s *Scheduler) startWaiting(changed bool) {
	var starts []uuid.UUID
	executing := map[uuid.UUID]int{}
	s.queue.yielding = map[uuid.UUID]int{}
	for run, project := range s.running {
		executing[project]++
		if s.yielding[run] {
			s.queue.countYielding(project)
		}
	}
	for !s.held() && len(s.running) < s.slots {
		next, found := s.queue.next(executing, func(run *waitingRun) bool {
			return !run.yields || s.idle.lets(func(string) bool { return true }) // the server takes every project
		})
		if !found {
			break
		}
		s.running[next.run] = next.project
		if next.yields {
			s.yielding[next.run] = true
		}
		starts = append(starts, next.run)
	}
	s.idle = nil
	s.mutex.Unlock()
	if changed || len(starts) > 0 {
		s.changed()
	}
	for _, run := range starts {
		s.start(run)
	}
}

// Done frees the slot of a run that ended and starts the run whose turn it is in it.
func (s *Scheduler) Done(run uuid.UUID) {
	s.mutex.Lock()
	if _, running := s.running[run]; !running {
		s.mutex.Unlock()
		return
	}
	delete(s.running, run)
	delete(s.yielding, run)
	s.startWaiting(true)
}

// Withdraw forgets a waiting run that will not execute: it was cancelled.
func (s *Scheduler) Withdraw(run uuid.UUID) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	s.queue.remove(run)
}

// Counts answers how many runs execute and how many wait for a slot.
func (s *Scheduler) Counts() (executing, waiting int) {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return len(s.running), len(s.queue.waiting)
}

// Slots is how many runs execute at once at most.
func (s *Scheduler) Slots() int { return s.slots }
