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
	// follows says the run is given files of the parts it needs (B168), which not every agent can
	// take; strandedSince is since when no connected one can, the zero time while one can.
	follows       bool
	strandedSince time.Time
	// prepares says the run is a part that others need, which the agents' dispatch places apart
	// (agentplacement.go).
	prepares bool
	// moved is why the run left an agent, which it never goes to again; nil for one that did not.
	moved    *model.Moved
	queuedAt time.Time
	// splitQueuedAt is when a part's split run was queued, zero for a run that is no part.
	splitQueuedAt time.Time
	// first is a run that goes first within its project (B174).
	first bool
	// yields is a run that goes last (B174): behind all other waiting work.
	yields bool
	// split is a part's split run.
	split uuid.UUID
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

// rankedAt is what it takes its turn by among the waiting work of its own project (B174).
func (w waitingRun) rankedAt() time.Time { return model.RankedAt(w.turnAt(), w.first) }

// redPartHold is how long at most the waiting parts of a split run with a red part go behind all
// other waiting work (B139): its author has a verdict to read, and a whole check of the other
// runs fits into it. Afterwards a part has its turn by its age again, so it is never passed for good.
const redPartHold = 5 * time.Minute

func compareWaiting(left, right waitingRun) int {
	if order := left.turnAt().Compare(right.turnAt()); order != 0 {
		return order
	}
	return slices.Compare(left.run[:], right.run[:])
}

// turns is the order in which waiting runs get the free slots (design B139), of the server's
// Scheduler and of the agents' dispatch: a slot goes to the run whose project executes the fewest
// runs now, among those to the oldest, so one project's runs never hold another's back for longer
// than until the next one ends. Within a project the oldest has the turn, a first run as if
// model.FirstLead older; between projects each counts with the own age of what it would get. So a
// project that uses first may be served later than its oldest run would have been. While slots are
// handed out, another project loses at most one tie for each run or unit that jumped ahead. As slots
// free, the order may differ further from the one without first; between projects it is still made
// by who executes fewest (B174). A project at its limit is passed over.
//
// Work that goes last (B174) is a tier of its own behind all other waiting work, the held one
// included, and gets no place that the parts still to come of the other runs are owed
// (turnscoming.go). Within it the same order holds. Among the other work a project counts without
// what it executes of this tier, so that yielding work never costs it a turn. The owner's mutex
// guards it.
type turns struct {
	waiting []waitingRun // oldest first
	// firsts counts the waiting runs that go first; with none, no project's candidate is looked for.
	firsts int
	// red says when the first part of a split run ended red, by split run, until the split run ends.
	red map[uuid.UUID]time.Time
	// limits are the projects' most runs executing at once; a project without an entry has none.
	limits map[uuid.UUID]int
	// yielding counts, of what each project executes now, the runs that go last. The owner sets it
	// with the counts it asks for a turn with.
	yielding map[uuid.UUID]int
	// coming are the parts that split runs have still to queue, by split run.
	coming map[uuid.UUID]*partsToCome
	// bounded says that the yielding work of a share gets no more than spare places.
	bounded bool
	spare   int
}

// add puts a run among the waiting ones; the caller has seen it is not among them.
func (t *turns) add(run waitingRun) {
	position, _ := slices.BinarySearchFunc(t.waiting, run, compareWaiting)
	t.waiting = slices.Insert(t.waiting, position, run)
	if run.first {
		t.firsts++
	}
	t.arrived(run.split, run.run)
}

func (t *turns) has(run uuid.UUID) bool {
	return slices.ContainsFunc(t.waiting, func(waiting waitingRun) bool { return waiting.run == run })
}

func (t *turns) remove(run uuid.UUID) {
	if position := slices.IndexFunc(t.waiting, func(waiting waitingRun) bool { return waiting.run == run }); position >= 0 {
		t.drop(position)
	}
	delete(t.red, run) // of a split run that ended
	t.ended(run)
}

// drop takes the waiting run at position out.
func (t *turns) drop(position int) {
	if t.waiting[position].first {
		t.firsts--
	}
	t.waiting = slices.Delete(t.waiting, position, position+1)
}

// reddened notes that a part of the split run ended red at redAt: its parts, waiting now or
// added later, go behind all other waiting work from then on (B139).
func (t *turns) reddened(split uuid.UUID, redAt time.Time) {
	if first, noted := t.red[split]; noted && !redAt.Before(first) {
		return
	}
	if t.red == nil {
		t.red = map[uuid.UUID]time.Time{}
	}
	t.red[split] = redAt
}

// held says whether the run is a part that still goes behind the others: for redPartHold from the
// first recorded red end of its split run.
func (t *turns) held(waiting *waitingRun, now time.Time) bool {
	first, red := t.red[waiting.split]
	return waiting.split != uuid.Nil && red && now.Before(first.Add(redPartHold))
}

// next takes the run whose turn it is among those eligible accepts, and counts it in running, the
// runs each project executes now; false when no waiting run has a turn.
func (t *turns) next(running map[uuid.UUID]int, eligible func(*waitingRun) bool) (waitingRun, bool) {
	position, found := t.turn(running, eligible)
	if !found {
		return waitingRun{}, false
	}
	return t.take(position, running), true
}

// take removes the waiting run at position and counts it in running.
func (t *turns) take(position int, running map[uuid.UUID]int) waitingRun {
	taken := t.waiting[position]
	t.drop(position)
	running[taken.project]++
	if taken.yields {
		t.countYielding(taken.project)
	}
	return taken
}

// countYielding counts one more run of the project that goes last among those it executes.
func (t *turns) countYielding(project uuid.UUID) {
	if t.yielding == nil {
		t.yielding = map[uuid.UUID]int{}
	}
	t.yielding[project]++
}

// turn is the position of the waiting run whose turn it is, taking nothing. eligible is asked only
// about runs that may have the turn before the one found so far, and may note on the run why it
// refused it.
func (t *turns) turn(running map[uuid.UUID]int, eligible func(*waitingRun) bool) (int, bool) {
	now := time.Now()
	for _, yields := range []bool{false, true} {
		ofTier, ahead := tier(yields, eligible), t.yielding
		if yields {
			ahead = nil
		}
		for _, held := range []bool{false, true} {
			if position, found := t.turnAmong(running, ahead, ofTier, now, held); found {
				return position, true
			}
		}
	}
	return -1, false
}

// tier is eligible among the runs that go last, or among the others; it asks eligible of no run of
// the other kind.
func tier(yields bool, eligible func(*waitingRun) bool) func(*waitingRun) bool {
	return func(run *waitingRun) bool { return run.yields == yields && eligible(run) }
}

// turnAmong is turn among the runs that are held, or among those that are not: each project's
// candidate is the run it would give the slot to (goesFirst), and the projects are compared by the
// runs they execute and then by their candidates' own age, so a project that takes a first run
// takes a young one into the comparison with the others (B174). A project is compared without its
// uncounted runs, its limit with them.
func (t *turns) turnAmong(
	running, uncounted map[uuid.UUID]int, eligible func(*waitingRun) bool, now time.Time, held bool,
) (int, bool) {
	best, fewest := -1, 0
	var passed map[uuid.UUID]bool // projects already looked at whose candidate is not their oldest run
	for position := range t.waiting {
		if best >= 0 && fewest == 0 && position > best {
			break // none executes fewer, and every later run is younger
		}
		oldest := &t.waiting[position]
		executes := running[oldest.project]
		count := executes - uncounted[oldest.project]
		if t.held(oldest, now) != held || t.atLimit(oldest.project, executes) ||
			best >= 0 && (count > fewest || count == fewest && position > best) || passed[oldest.project] || !eligible(oldest) {
			continue
		}
		candidate := t.goesFirst(position, eligible, now, held)
		if candidate != position {
			if passed == nil {
				passed = map[uuid.UUID]bool{}
			}
			passed[oldest.project] = true
		}
		if best < 0 || count < fewest || candidate < best {
			best, fewest = candidate, count
		}
	}
	return best, best >= 0
}

// turnOf is the position of the run the project would give a slot to before its units, which rank
// at before: among its runs that are not held and rank before them. eligible is asked of no other.
func (t *turns) turnOf(project uuid.UUID, before time.Time, eligible func(*waitingRun) bool, now time.Time) (int, bool) {
	for position := range t.waiting {
		waiting := &t.waiting[position]
		if waiting.project == project && waiting.rankedAt().Before(before) && !t.held(waiting, now) && eligible(waiting) {
			return t.goesFirst(position, eligible, now, false), true
		}
	}
	return -1, false
}

// goesFirst is the position of the run a project would give the slot to whose oldest eligible run
// waits at oldest: that one, or a first run of the project that ranks before it (B174).
func (t *turns) goesFirst(oldest int, eligible func(*waitingRun) bool, now time.Time, held bool) int {
	chosen := oldest
	if t.firsts == 0 {
		return chosen
	}
	for position := oldest + 1; position < len(t.waiting); position++ {
		candidate := &t.waiting[position]
		if candidate.turnAt().Add(-model.FirstLead).After(t.waiting[chosen].rankedAt()) {
			break // no later run ranks before the chosen one
		}
		if candidate.first && candidate.project == t.waiting[oldest].project && t.held(candidate, now) == held &&
			candidate.rankedAt().Before(t.waiting[chosen].rankedAt()) && eligible(candidate) {
			chosen = position
		}
	}
	return chosen
}

// leadingUnits is the index of the project's waiting units that rank first, -1 when it has none:
// those that go last rank behind all its others.
func leadingUnits(units []model.WaitingUnits, project uuid.UUID) int {
	leading := -1
	for index, waiting := range units {
		if waiting.Project == project && waiting.Units > 0 && (leading < 0 || unitsBefore(waiting, units[leading])) {
			leading = index
		}
	}
	return leading
}

// unitsBefore says whether a project's units rank before others of its own.
func unitsBefore(units, others model.WaitingUnits) bool {
	if units.Last != others.Last {
		return others.Last
	}
	return units.RankedAt().Before(others.RankedAt())
}

// takeUnits takes count of each project's waiting units away, those that rank first first.
func takeUnits(waiting []model.WaitingUnits, counts map[uuid.UUID]int) {
	for project, count := range counts {
		for index := leadingUnits(waiting, project); count > 0 && index >= 0; index = leadingUnits(waiting, project) {
			taken := min(count, waiting[index].Units)
			waiting[index].Units -= taken
			count -= taken
		}
	}
}

// atLimit says whether a project that executes count runs takes no further one.
func (t *turns) atLimit(project uuid.UUID, count int) bool {
	limit, limited := t.limits[project]
	return limited && count >= limit
}

// share says how many of free slots each project's waiting units get, and how many its waiting
// runs: slot by slot in the order of next, among the waiting units and the waiting runs eligible
// accepts. It takes nothing and counts nothing: executing and the waiting runs are left as they
// are.
func (t *turns) share(
	free int, executing map[uuid.UUID]int, units []model.WaitingUnits, eligible func(*waitingRun) bool,
) (shares, granted map[uuid.UUID]int) {
	runs := turns{
		waiting: slices.Clone(t.waiting), firsts: t.firsts, red: t.red, limits: t.limits,
		yielding: maps.Clone(t.yielding), bounded: t.bounded, spare: t.spare,
	}
	running, left := maps.Clone(executing), slices.Clone(units)
	if running == nil {
		running = map[uuid.UUID]int{}
	}
	shares, granted = map[uuid.UUID]int{}, map[uuid.UUID]int{}
	for range free {
		due := runs.due(running, left, eligible)
		runs.spare-- // whoever takes the place: what is to spare for the work that goes last is less
		switch {
		case due.run >= 0:
			granted[runs.take(due.run, running).project]++
		case due.units >= 0:
			project := left[due.units].Project
			if left[due.units].Last {
				runs.countYielding(project)
			}
			left[due.units].Units--
			running[project]++
			shares[project]++
		default:
			return shares, granted
		}
	}
	return shares, granted
}

// slot is what a free slot goes to, the waiting run at run or a unit of the units at units, the
// other -1, both when nothing waits; executing and age are what it is compared by between
// projects.
type slot struct {
	run, units int
	executing  int
	age        time.Time
}

// before says whether the slot's turn comes before other's: fewer runs executing, then the older,
// then units before a run as old, then the order they wait in.
func (s slot) before(other slot) bool {
	if s.run < 0 && s.units < 0 {
		return false
	}
	return other.run < 0 && other.units < 0 || cmp.Or(
		cmp.Compare(s.executing, other.executing), s.age.Compare(other.age),
		cmp.Compare(s.run, other.run), cmp.Compare(s.units, other.units),
	) < 0
}

// due is what the next free slot goes to among the waiting units and runs: among those that go
// last only when nothing else has a turn and a place is to spare for them (B174).
func (t *turns) due(running map[uuid.UUID]int, units []model.WaitingUnits, eligible func(*waitingRun) bool) slot {
	now := time.Now()
	due := t.dueAmong(running, units, tier(false, eligible), now, false)
	if due.run >= 0 || due.units >= 0 || t.bounded && t.spare <= 0 {
		return due
	}
	return t.dueAmong(running, units, tier(true, eligible), now, true)
}

// dueAmong is due among the work that goes last, or among the other work; eligible takes only
// runs of that kind. A project with units waiting stands with its candidate: the run that ranks
// before them within it (B174), else the units. A held run goes behind all units of its kind.
func (t *turns) dueAmong(
	running map[uuid.UUID]int, units []model.WaitingUnits, eligible func(*waitingRun) bool, now time.Time, yields bool,
) slot {
	due := slot{run: -1, units: -1}
	// compared is what a project executes for the comparison with others
	compared := func(project uuid.UUID) int {
		if yields {
			return running[project]
		}
		return running[project] - t.yielding[project]
	}
	withUnits := map[uuid.UUID]bool{}
	for index, waiting := range units {
		// each project stands once: with the units of it that rank first
		if waiting.Last != yields || index != leadingUnits(units, waiting.Project) || t.atLimit(waiting.Project, running[waiting.Project]) {
			continue
		}
		withUnits[waiting.Project] = true
		count := compared(waiting.Project)
		candidate := slot{run: -1, units: index, executing: count, age: waiting.Since}
		position, found := t.turnOf(waiting.Project, waiting.RankedAt(), eligible, now)
		if found {
			candidate = slot{run: position, units: -1, executing: count, age: t.waiting[position].turnAt()}
		}
		if candidate.before(due) {
			due = candidate
		}
	}
	position, found := t.turn(running, func(run *waitingRun) bool { return !withUnits[run.project] && eligible(run) })
	if found && (len(withUnits) == 0 || !t.held(&t.waiting[position], now)) {
		candidate := slot{run: position, units: -1, executing: compared(t.waiting[position].project), age: t.waiting[position].turnAt()}
		if candidate.before(due) {
			due = candidate
		}
	}
	return due
}
