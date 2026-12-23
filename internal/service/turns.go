package service

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// waitingRun is a queued run without a slot, ordered by when it was queued, a part by when its
// split run was.
type waitingRun struct {
	run     uuid.UUID
	project uuid.UUID
	// projectName is what a restricted agent is matched by (B158), the agents' dispatch alone.
	projectName string
	queuedAt    time.Time
	// splitQueuedAt is when a part's split run was queued, zero for a run that is no part.
	splitQueuedAt time.Time
	// The agents' dispatch routes by the run's image (agentroute.go): when it took the run, and
	// whether a free slot was passed over for the image. The Scheduler leaves them zero.
	image          string
	affinity       affinityKey
	last           uuid.UUID // who last executed affinity, when the run was given away
	offered        time.Time
	waitedForImage bool
	// The run's failed plannings; younger runs pass it until it may be tried again.
	planningTries
	departureCount
}

// turnAt is what the run takes its turn by (model.Run.TurnAt).
func (w waitingRun) turnAt() time.Time { return cmp.Or(w.splitQueuedAt, w.queuedAt) }

func compareWaiting(left, right waitingRun) int {
	if order := left.turnAt().Compare(right.turnAt()); order != 0 {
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
// runs each project executes now; false when no waiting run has a turn.
func (t *turns) next(running map[uuid.UUID]int, eligible func(*waitingRun) bool) (waitingRun, bool) {
	position, found := t.turn(running, eligible)
	if !found {
		return waitingRun{}, false
	}
	taken := t.waiting[position]
	t.waiting = slices.Delete(t.waiting, position, position+1)
	running[taken.project]++
	return taken, true
}

// turn is the position of the waiting run whose turn it is, taking nothing. eligible is asked only
// about runs that would have the turn before the one found so far, and may note on the run why it
// refused it.
func (t *turns) turn(running map[uuid.UUID]int, eligible func(*waitingRun) bool) (int, bool) {
	best, fewest := -1, 0
	for position := range t.waiting {
		candidate := &t.waiting[position]
		count := running[candidate.project]
		if t.atLimit(candidate.project, count) || (best >= 0 && count >= fewest) || !eligible(candidate) {
			continue
		}
		best, fewest = position, count
		if count == 0 {
			break // none executes fewer, and every later run is younger
		}
	}
	return best, best >= 0
}

// atLimit says whether a project that executes count runs takes no further one.
func (t *turns) atLimit(project uuid.UUID, count int) bool {
	limit, limited := t.limits[project]
	return limited && count >= limit
}

// share says how many of free slots each project's waiting units get, and how many the waiting
// runs: slot by slot in the order of next, among the waiting units and the waiting runs eligible
// accepts, the units before a run as old as they are. It takes nothing and counts nothing:
// executing and the waiting runs are left as they are.
func (t *turns) share(
	free int, executing map[uuid.UUID]int, units []model.WaitingUnits, eligible func(*waitingRun) bool,
) (shares map[uuid.UUID]int, granted int) {
	runs := turns{waiting: slices.Clone(t.waiting), limits: t.limits}
	running, left := maps.Clone(executing), slices.Clone(units)
	if running == nil {
		running = map[uuid.UUID]int{}
	}
	shares = map[uuid.UUID]int{}
	for range free {
		best := -1
		for position, project := range left {
			count := running[project.Project]
			if project.Units <= 0 || t.atLimit(project.Project, count) {
				continue
			}
			if best < 0 || cmp.Or(cmp.Compare(count, running[left[best].Project]), project.Since.Compare(left[best].Since)) < 0 {
				best = position
			}
		}
		position, found := runs.turn(running, eligible)
		if found && (best < 0 || cmp.Or(
			cmp.Compare(running[runs.waiting[position].project], running[left[best].Project]),
			runs.waiting[position].turnAt().Compare(left[best].Since),
		) < 0) {
			runs.next(running, eligible)
			granted++
			continue
		}
		if best < 0 {
			break
		}
		left[best].Units--
		running[left[best].Project]++
		shares[left[best].Project]++
	}
	return shares, granted
}
