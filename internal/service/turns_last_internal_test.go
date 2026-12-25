package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func goingLast(run waitingRun) waitingRun {
	run.yields = true
	return run
}

var lastStart = time.Date(2026, 12, 25, 1, 0, 0, 0, time.UTC)

func lastRun(name byte, project uuid.UUID, queued int) waitingRun {
	return waitingRun{run: uuid.UUID{name}, project: project, queuedAt: lastStart.Add(time.Duration(queued) * time.Second)}
}

func namesOf(queue *turns, running map[uuid.UUID]int) []byte {
	var names []byte
	for {
		next, found := queue.next(running, func(*waitingRun) bool { return true })
		if !found {
			return names
		}
		names = append(names, next.run[0])
	}
}

// Work that goes last has its turn behind all other waiting work, also work queued later and the
// held parts of a red split run; within it the order is the usual one (B174).
func TestWorkThatGoesLastHasItsTurnBehindAllOtherWork(t *testing.T) {
	t.Parallel()
	one, other, red := uuid.New(), uuid.New(), uuid.New()
	part := func(run waitingRun) waitingRun {
		run.split = red
		return run
	}
	queue := turns{}
	for _, run := range []waitingRun{
		goingLast(part(lastRun(1, one, 0))), goingLast(lastRun(2, one, 1)), part(lastRun(3, one, 2)),
		goingLast(lastRun(4, other, 3)), lastRun(5, other, 60), goingFirst(lastRun(6, one, 90)),
	} {
		queue.add(run)
	}
	queue.reddened(red, time.Now())

	require.Equal(t, []byte{5, 6, 3, 4, 2, 1}, namesOf(&queue, map[uuid.UUID]int{}))
}

// What a project executes of the work that goes last costs it no turn among the other work, and
// counts in its limit and among the work that goes last.
func TestYieldingWorkThatRunsCostsItsProjectNoTurn(t *testing.T) {
	t.Parallel()
	one, other := uuid.New(), uuid.New()
	for name, table := range map[string]struct {
		limits map[uuid.UUID]int
		runs   []waitingRun
		turns  []byte
	}{
		"the older run of the project with yielding work runs": {
			runs: []waitingRun{lastRun(1, one, 0), lastRun(2, other, 10)}, turns: []byte{1, 2},
		},
		"it counts among the work that goes last": {
			runs: []waitingRun{goingLast(lastRun(1, one, 0)), goingLast(lastRun(2, other, 10))}, turns: []byte{2, 1},
		},
		"it counts in the limit": {
			limits: map[uuid.UUID]int{one: 2}, runs: []waitingRun{lastRun(1, one, 0), lastRun(2, other, 10)}, turns: []byte{2},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := turns{limits: table.limits, yielding: map[uuid.UUID]int{one: 2}}
			running := map[uuid.UUID]int{one: 2, other: 1}
			for _, run := range table.runs {
				queue.add(run)
			}

			require.Equal(t, table.turns, namesOf(&queue, running))
		})
	}
}

// Units that go last get the places no other work takes, and no more of them than are to spare.
func TestUnitsThatGoLastAreSharedBehindAllOtherWork(t *testing.T) {
	t.Parallel()
	one, other := uuid.New(), uuid.New()
	units := func(project uuid.UUID, count int, last bool) model.WaitingUnits {
		return model.WaitingUnits{Project: project, Units: count, Since: lastStart, Last: last}
	}
	for name, table := range map[string]struct {
		units   []model.WaitingUnits
		runs    []waitingRun
		bounded bool
		spare   int
		shares  map[uuid.UUID]int
		granted map[uuid.UUID]int
	}{
		"behind a run queued later": {
			units: []model.WaitingUnits{units(one, 9, true)}, runs: []waitingRun{lastRun(1, other, 60)},
			shares: map[uuid.UUID]int{one: 3}, granted: map[uuid.UUID]int{other: 1},
		},
		"a yielding run behind units queued later": {
			units: []model.WaitingUnits{units(one, 9, false)}, runs: []waitingRun{goingLast(lastRun(1, other, -60))},
			shares: map[uuid.UUID]int{one: 4}, granted: map[uuid.UUID]int{},
		},
		"a project's other units before those that go last": {
			units:  []model.WaitingUnits{units(one, 9, true), units(one, 3, false)},
			shares: map[uuid.UUID]int{one: 4}, granted: map[uuid.UUID]int{},
		},
		"no more than are to spare": {
			units: []model.WaitingUnits{units(one, 9, true)}, runs: []waitingRun{goingLast(lastRun(1, other, 0))},
			bounded: true, spare: 2, shares: map[uuid.UUID]int{one: 1}, granted: map[uuid.UUID]int{other: 1},
		},
		"a place other work takes is not to spare any more": {
			units:   []model.WaitingUnits{units(one, 3, false), units(other, 5, true)},
			bounded: true, spare: 3, shares: map[uuid.UUID]int{one: 3}, granted: map[uuid.UUID]int{},
		},
		"none to spare, the others still go": {
			units: []model.WaitingUnits{units(one, 9, true)}, runs: []waitingRun{lastRun(1, other, 0)},
			bounded: true, shares: map[uuid.UUID]int{}, granted: map[uuid.UUID]int{other: 1},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := turns{bounded: table.bounded, spare: table.spare}
			for _, run := range table.runs {
				queue.add(run)
			}

			shares, granted := queue.share(4, nil, table.units, func(*waitingRun) bool { return true })

			require.Equal(t, table.shares, shares)
			require.Equal(t, table.granted, granted)
		})
	}
}

// What a split run has still to bring is what it was last said to bring, less what arrived in the
// queue or ended.
func TestThePartsToComeGoAsTheyArriveOrEnd(t *testing.T) {
	t.Parallel()
	project, split := uuid.New(), uuid.New()
	queue := turns{}
	all := func(string) bool { return true }
	owed := func() int {
		places, _ := queue.owed(map[uuid.UUID]int{project: 1}, all)
		return places
	}
	queue.add(waitingRun{run: uuid.UUID{1}, project: project, split: split})

	require.False(t, queue.expect(split, project, "one", 3, []uuid.UUID{{1}, {2}, {3}}), "more to come, not fewer")
	require.Equal(t, 5, owed(), "3 without runs, 2 queued that have not arrived")
	places, _ := queue.owed(nil, func(name string) bool { return name != "one" })
	require.Zero(t, places, "an agent that takes another project keeps nothing free")

	queue.add(waitingRun{run: uuid.UUID{2}, project: project, split: split})
	require.Equal(t, 4, owed())
	queue.remove(uuid.UUID{3})
	require.Equal(t, 3, owed(), "a part answered from the record never arrives")
	queue.limits = map[uuid.UUID]int{project: 3}
	require.Equal(t, 2, owed(), "no more than the project may still execute")
	require.True(t, queue.expect(split, project, "one", 1, nil))
	require.Equal(t, 1, owed())
	queue.remove(split)
	require.Zero(t, owed())
}

// A fleet keeps as many places free as there are parts to come, counted over the agents that take
// their project.
func TestAnAgentTakesNoYieldingWorkWhileTheFleetsFreePlacesAreOwed(t *testing.T) {
	t.Parallel()
	project, split := uuid.New(), uuid.New()
	open := model.NewAgentScope(nil, nil)
	first, second := &dispatchedAgent{key: uuid.New(), free: 2, scope: open}, &dispatchedAgent{key: uuid.New(), free: 3, scope: open}
	dispatch := &AgentDispatch{agents: map[uuid.UUID]*dispatchedAgent{first.key: first, second.key: second}}

	require.Positive(t, dispatch.spareFor(first, nil))
	dispatch.queue.expect(split, project, "one", 4, nil)
	require.Equal(t, 1, dispatch.spareFor(first, nil))
	dispatch.queue.expect(split, project, "one", 5, nil)
	require.Zero(t, dispatch.spareFor(first, nil))
	require.Zero(t, dispatch.spareFor(second, nil))
}

// A split run is told with its followers not queued yet, its closing part while all that ended is
// green, and its queued runs; one that ended or goes last itself owes nothing.
func TestASplitRunTellsWhatItHasStillToBring(t *testing.T) {
	t.Parallel()
	parent := model.Run{
		ID: uuid.New(), State: model.RunStateRunning,
		Recipe: model.Recipe{
			Parts: []model.Part{
				{Name: "build", Shards: 1},
				{Name: "service", Shards: 4, Needs: []string{"build"}},
				{Name: "closing", Shards: 1, Closing: true},
			},
		},
	}
	build := func(state model.RunState, verdict model.Verdict) []model.Run {
		return []model.Run{{ID: uuid.UUID{1}, Part: "build", State: state, Verdict: verdict}}
	}
	ended := parent
	ended.State = model.RunStateCancelled
	yielding := parent
	yielding.Last = true

	for name, table := range map[string]struct {
		parent   model.Run
		parts    []model.Run
		unqueued int
		queued   []uuid.UUID
	}{
		"at its queueing":     {parent: parent, parts: build(model.RunStateQueued, ""), unqueued: 5, queued: []uuid.UUID{{1}}},
		"while its part runs": {parent: parent, parts: build(model.RunStateRunning, ""), unqueued: 5},
		"a red part: no closing part": {
			parent: parent, parts: build(model.RunStateFinished, model.VerdictRed), unqueued: 4,
		},
		"ended":     {parent: ended, parts: build(model.RunStateQueued, "")},
		"goes last": {parent: yielding, parts: build(model.RunStateQueued, "")},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var unqueued int
			var queued []uuid.UUID
			service := &PartsService{
				owing: map[uuid.UUID]bool{}, coming: func(_ model.Run, count int, runs []uuid.UUID) { unqueued, queued = count, runs },
			}

			service.tellComing(table.parent, table.parts)

			require.Equal(t, table.unqueued, unqueued)
			require.Equal(t, table.queued, queued)
			// a resynchronisation that does not list it looks at it again while it is owed places
			require.Equal(t, table.unqueued > 0, len(service.alsoOwing(nil)) == 1)
		})
	}
}
