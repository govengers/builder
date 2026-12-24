package service

import (
	"cmp"
	"maps"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

// mainTurn, mainTurnAmong and mainShare are the turns as they were before a run could go first
// (B139), kept as the reference: without a first run the order is exactly theirs (B174).
func mainTurn(queue *turns, running map[uuid.UUID]int, eligible func(*waitingRun) bool) (int, bool) {
	now := time.Now()
	if position, found := mainTurnAmong(queue, running, eligible, now, false); found {
		return position, true
	}
	return mainTurnAmong(queue, running, eligible, now, true)
}

func mainTurnAmong(queue *turns,
	running map[uuid.UUID]int, eligible func(*waitingRun) bool, now time.Time, held bool,
) (int, bool) {
	best, fewest := -1, 0
	for position := range queue.waiting {
		candidate := &queue.waiting[position]
		count := running[candidate.project]
		if queue.held(candidate, now) != held || queue.atLimit(candidate.project, count) || (best >= 0 && count >= fewest) ||
			!eligible(candidate) {
			continue
		}
		best, fewest = position, count
		if count == 0 {
			break // none executes fewer, and every later run is younger
		}
	}
	return best, best >= 0
}

func mainShare(queue *turns,
	free int, executing map[uuid.UUID]int, units []model.WaitingUnits, eligible func(*waitingRun) bool,
) (shares map[uuid.UUID]int, granted int) {
	runs := turns{waiting: slices.Clone(queue.waiting), red: queue.red, limits: queue.limits}
	running, left := maps.Clone(executing), slices.Clone(units)
	if running == nil {
		running = map[uuid.UUID]int{}
	}
	shares = map[uuid.UUID]int{}
	for range free {
		best := -1
		for position, project := range left {
			count := running[project.Project]
			if project.Units <= 0 || queue.atLimit(project.Project, count) {
				continue
			}
			if best < 0 || cmp.Or(cmp.Compare(count, running[left[best].Project]), project.Since.Compare(left[best].Since)) < 0 {
				best = position
			}
		}
		position, found := mainTurn(&runs, running, eligible)
		if found && (best < 0 || !runs.held(&runs.waiting[position], time.Now()) && cmp.Or(
			cmp.Compare(running[runs.waiting[position].project], running[left[best].Project]),
			runs.waiting[position].turnAt().Compare(left[best].Since),
		) < 0) {
			runs.take(position, running)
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

// Without a first run anywhere the turns, of runs and of units, are those of the reference.
func TestWithoutAFirstRunTheTurnsAreThoseOfBefore(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(1, 2)) //nolint:gosec // G404: a table of queues, the same every time
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	for table := range 500 {
		queue, executing, units := randomTurns(random, start)
		refused := uuid.UUID{byte(random.Uint32() % 24)}
		eligible := func(run *waitingRun) bool { return run.run != refused }
		free := random.IntN(12)

		shares, granted := queue.share(free, executing, units, eligible)
		before, count := mainShare(&queue, free, executing, units, eligible)

		require.Equal(t, before, shares, "table %d", table)
		total := 0
		for _, of := range granted {
			total += of
		}
		require.Equal(t, count, total, "table %d", table)
		for running := maps.Clone(executing); ; {
			expected, expecting := mainTurn(&queue, running, eligible)
			position, found := queue.turn(running, eligible)
			require.Equal(t, expecting, found, "table %d", table)
			if !found {
				break
			}
			require.Equal(t, expected, position, "table %d", table)
			queue.take(position, running)
		}
	}
}

// randomTurns are waiting runs of four projects, some parts of a split run that may have a red one,
// with what each project executes, its limit and its waiting units.
func randomTurns(random *rand.Rand, start time.Time) (turns, map[uuid.UUID]int, []model.WaitingUnits) {
	projects := []uuid.UUID{{1}, {2}, {3}, {4}}
	split := uuid.UUID{9}
	someTime := func() time.Time { return start.Add(time.Duration(random.IntN(20)) * time.Minute) }
	queue := turns{limits: map[uuid.UUID]int{}}
	for index := range byte(random.Uint32() % 24) {
		run := waitingRun{run: uuid.UUID{index + 1}, project: projects[random.IntN(len(projects))], queuedAt: someTime()}
		if random.IntN(5) == 0 {
			run.split = split
		}
		queue.add(run)
	}
	if random.IntN(2) == 0 {
		queue.reddened(split, time.Now())
	}
	executing := map[uuid.UUID]int{}
	var units []model.WaitingUnits
	for _, project := range projects {
		executing[project] = random.IntN(3)
		if random.IntN(4) == 0 {
			queue.limits[project] = 1 + random.IntN(4)
		}
		if random.IntN(2) == 0 {
			units = append(units, model.WaitingUnits{Project: project, Units: random.IntN(4), Since: someTime()})
		}
	}
	sortUnits(units)
	return queue, executing, units
}

// With first runs, a run or unit of a project that has none is handed out later than by the
// reference by at most as many places as runs and units jumped ahead of it (B174).
func TestAProjectWithoutAFirstRunLosesAtMostATieForEachJump(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(3, 4)) //nolint:gosec // G404: a table of queues, the same every time
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	for table := range 2000 {
		queue, executing, units := randomTurns(random, start)
		uses := randomFirsts(random, start, &queue, &units)

		before, _ := handOut(queue, executing, units, true)
		after, jumps := handOut(queue, executing, units, false)

		for item, place := range after {
			if !uses[item.project] {
				expected, handed := before[item]
				require.True(t, handed, "table %d: %v is handed out only now", table, item)
				require.LessOrEqual(t, place-expected, jumps[item], "table %d: %v", table, item)
			}
		}
	}
}

// randomFirsts lets projects 1 and 2 use first: some of their waiting runs go first, and they may
// have units of first runs waiting. It answers which projects do.
func randomFirsts(random *rand.Rand, start time.Time, queue *turns, units *[]model.WaitingUnits) map[uuid.UUID]bool {
	uses := map[uuid.UUID]bool{}
	for index := range queue.waiting {
		if waiting := &queue.waiting[index]; waiting.project[0] <= 2 && random.IntN(3) == 0 {
			waiting.first, uses[waiting.project] = true, true
			queue.firsts++
		}
	}
	for _, project := range []uuid.UUID{{1}, {2}} {
		if random.IntN(3) == 0 {
			since := start.Add(time.Duration(random.IntN(20)) * time.Minute)
			*units, uses[project] = append(*units, model.WaitingUnits{Project: project, Units: 1 + random.IntN(3), Since: since, First: true}), true
		}
	}
	sortUnits(*units)
	return uses
}

// In one decision from the same state the winner differs from the reference's only where the
// reference's winner is a project with first work: the others are never pushed back by first
// itself (B174).
func TestOneDecisionDiffersOnlyAgainstAProjectThatUsesFirst(t *testing.T) {
	t.Parallel()
	random := rand.New(rand.NewPCG(5, 6)) //nolint:gosec // G404: a table of queues, the same every time
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	differed := 0
	for table := range 2000 {
		queue, executing, units := randomTurns(random, start)
		uses := randomFirsts(random, start, &queue, &units)

		before, _ := handOne(&turns{waiting: slices.Clone(queue.waiting), red: queue.red, limits: queue.limits},
			maps.Clone(executing), together(units), true)
		after, _ := handOne(&turns{waiting: slices.Clone(queue.waiting), firsts: queue.firsts, red: queue.red, limits: queue.limits},
			maps.Clone(executing), slices.Clone(units), false)

		if before.item.project != after.item.project {
			differed++
			require.True(t, uses[before.item.project], "table %d: %v for %v", table, after.item, before.item)
		}
	}
	require.Positive(t, differed, "the table meets no difference")
}

// handedOut names a run, or the nth unit of a project, that got a slot.
type handedOut struct {
	project, run uuid.UUID
	unit         int
}

// handOut gives out one slot after the other, none freed, by the reference or by the turns, and
// answers the place of each run and unit and how many had jumped ahead of older work of their own
// project before it.
func handOut(
	queue turns, executing map[uuid.UUID]int, units []model.WaitingUnits, reference bool,
) (places, jumps map[handedOut]int) {
	queue.waiting = slices.Clone(queue.waiting)
	running, left := maps.Clone(executing), slices.Clone(units)
	if reference {
		left = together(left)
	}
	places, jumps = map[handedOut]int{}, map[handedOut]int{}
	given, jumped := map[uuid.UUID]int{}, 0
	for place := 0; ; place++ {
		got, found := handOne(&queue, running, left, reference)
		if !found {
			return places, jumps
		}
		item := got.item
		if item.run == uuid.Nil {
			item.unit, given[item.project] = given[item.project], given[item.project]+1
		}
		places[item], jumps[item] = place, jumped
		if got.first && waitsOlder(queue, left, item.project, got.age) {
			jumped++
		}
	}
}

// got is what got a slot, whether that goes first, and its own age.
type got struct {
	item  handedOut
	first bool
	age   time.Time
}

// handOne gives the next slot out.
func handOne(
	queue *turns, running map[uuid.UUID]int, units []model.WaitingUnits, reference bool,
) (got, bool) {
	eligible := func(*waitingRun) bool { return true }
	var shares map[uuid.UUID]int
	if reference {
		var count int
		if shares, count = mainShare(queue, 1, running, units, eligible); count > 0 {
			position, _ := mainTurn(queue, running, eligible)
			return taken(queue.take(position, running)), true
		}
	} else {
		var granted map[uuid.UUID]int
		if shares, granted = queue.share(1, running, units, eligible); len(granted) > 0 {
			position, _ := queue.turn(running, func(run *waitingRun) bool { return granted[run.project] > 0 })
			return taken(queue.take(position, running)), true
		}
	}
	for project := range shares {
		group := units[leadingUnits(units, project)]
		takeUnits(units, shares)
		running[project]++
		return got{item: handedOut{project: project}, first: group.First, age: group.Since}, true
	}
	return got{}, false
}

func taken(run waitingRun) got {
	return got{item: handedOut{project: run.project, run: run.run}, first: run.first, age: run.turnAt()}
}

// waitsOlder says whether work of the project that does not go first and is as old as age or older
// still waits: what a first one then jumped.
func waitsOlder(queue turns, units []model.WaitingUnits, project uuid.UUID, age time.Time) bool {
	return slices.ContainsFunc(queue.waiting, func(run waitingRun) bool {
		return run.project == project && !run.first && !run.turnAt().After(age)
	}) || slices.ContainsFunc(units, func(group model.WaitingUnits) bool {
		return group.Project == project && !group.First && group.Units > 0 && !group.Since.After(age)
	})
}

// together are the units as the reference takes them: one group a project, as old as its oldest, in
// the order the record answers them.
func together(units []model.WaitingUnits) []model.WaitingUnits {
	var one []model.WaitingUnits
	for _, group := range units {
		if group.Units == 0 {
			continue
		}
		index := slices.IndexFunc(one, func(other model.WaitingUnits) bool { return other.Project == group.Project })
		if index < 0 {
			one = append(one, model.WaitingUnits{Project: group.Project, Units: group.Units, Since: group.Since})
			continue
		}
		one[index].Units += group.Units
		if group.Since.Before(one[index].Since) {
			one[index].Since = group.Since
		}
	}
	sortUnits(one)
	return one
}

// sortUnits puts waiting units in the order the record answers them.
func sortUnits(units []model.WaitingUnits) {
	slices.SortFunc(units, func(left, right model.WaitingUnits) int {
		return cmp.Or(left.Since.Compare(right.Since), slices.Compare(left.Project[:], right.Project[:]))
	})
}
