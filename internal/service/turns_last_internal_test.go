package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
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
