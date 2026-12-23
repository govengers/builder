package service

import (
	"slices"
	"time"

	"github.com/google/uuid"
)

// waitingRun is a queued run without a slot, ordered by when it was queued.
type waitingRun struct {
	run     uuid.UUID
	project uuid.UUID
	// projectName is what a restricted agent is matched by (B158), the agents' dispatch alone.
	projectName string
	queuedAt    time.Time
	// The agents' dispatch routes by the run's image (agentroute.go): when it took the run, and
	// whether a free slot was passed over for the image. The Scheduler leaves them zero.
	image          string
	affinity       affinityKey
	last           uuid.UUID // who last executed affinity, when the run was given away
	offered        time.Time
	waitedForImage bool
	// notBefore is when a run whose planning failed is tried again; meanwhile younger runs pass it.
	notBefore time.Time
	// departure is the last end of a holder of its image the run waited anew for, departures how
	// many it did (imageWaitLimit).
	departure  time.Time
	departures int
}

func compareWaiting(left, right waitingRun) int {
	if order := left.queuedAt.Compare(right.queuedAt); order != 0 {
		return order
	}
	return slices.Compare(left.run[:], right.run[:])
}

// turns is the order in which waiting runs get the free slots (design B139), of the server's
// Scheduler and of the agents' dispatch: a slot goes to the run whose project executes the fewest
// runs now, among those to the oldest, so one project's runs never hold another's back for longer
// than until the next one ends. A project at its limit is passed over. The owner's mutex guards
// it.
type turns struct {
	waiting []waitingRun // oldest first
	// limits are the projects' most runs executing at once; a project without an entry has none.
	limits map[uuid.UUID]int
}

// add puts a run among the waiting ones; the caller has seen it is not among them.
func (t *turns) add(run waitingRun) {
	position, _ := slices.BinarySearchFunc(t.waiting, run, compareWaiting)
	t.waiting = slices.Insert(t.waiting, position, run)
}

func (t *turns) has(run uuid.UUID) bool {
	return slices.ContainsFunc(t.waiting, func(waiting waitingRun) bool { return waiting.run == run })
}

func (t *turns) remove(run uuid.UUID) {
	t.waiting = slices.DeleteFunc(t.waiting, func(waiting waitingRun) bool { return waiting.run == run })
}

// next takes the run whose turn it is among those eligible accepts, and counts it in running, the
// runs each project executes now. eligible is asked only about runs that would have the turn
// before the one found so far, and may note on the run why it refused it; false when no waiting
// run has a turn.
func (t *turns) next(running map[uuid.UUID]int, eligible func(*waitingRun) bool) (waitingRun, bool) {
	best, fewest := -1, 0
	for position := range t.waiting {
		candidate := &t.waiting[position]
		count := running[candidate.project]
		if limit, limited := t.limits[candidate.project]; limited && count >= limit {
			continue
		}
		if (best >= 0 && count >= fewest) || !eligible(candidate) {
			continue
		}
		best, fewest = position, count
		if count == 0 {
			break // none executes fewer, and every later run is younger
		}
	}
	if best < 0 {
		return waitingRun{}, false
	}
	taken := t.waiting[best]
	t.waiting = slices.Delete(t.waiting, best, best+1)
	running[taken.project]++
	return taken, true
}
