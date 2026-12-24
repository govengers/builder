package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func goingFirst(run waitingRun) waitingRun {
	run.first = true
	return run
}

// A first run goes first within its project, as if queued model.FirstLead earlier, and takes no
// turn from another project (B174).
func TestAFirstRunGoesFirstWithinItsProjectOnly(t *testing.T) {
	t.Parallel()
	one, other, split := uuid.New(), uuid.New(), uuid.New()
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	lead := int(model.FirstLead / time.Second)
	run := func(name byte, project uuid.UUID, queued int) waitingRun {
		return waitingRun{run: uuid.UUID{name}, project: project, queuedAt: start.Add(time.Duration(queued) * time.Second)}
	}
	part := func(waiting waitingRun) waitingRun {
		waiting.split = split
		return waiting
	}

	for name, table := range map[string]struct {
		runs    []waitingRun
		running map[uuid.UUID]int
		red     bool // the split run has a red part
		turns   []byte
	}{
		"before what its project queued earlier": {
			runs: []waitingRun{run(1, one, 0), run(2, one, 10), goingFirst(run(3, one, 20))}, turns: []byte{3, 1, 2},
		},
		"the oldest of the first runs first": {
			runs: []waitingRun{run(1, one, 0), goingFirst(run(2, one, 10)), goingFirst(run(3, one, 20))}, turns: []byte{2, 3, 1},
		},
		"a first run wins its project no tie against an older run of another": {
			runs: []waitingRun{run(1, one, 0), run(2, other, 10), goingFirst(run(3, one, 20))}, turns: []byte{2, 3, 1},
		},
		"the oldest project's first run goes before its older ones": {
			runs: []waitingRun{run(1, other, 0), run(2, one, 10), goingFirst(run(3, one, 20))}, turns: []byte{1, 3, 2},
		},
		"the project that executes the fewest still goes first": {
			running: map[uuid.UUID]int{one: 1},
			runs:    []waitingRun{goingFirst(run(1, one, 0)), run(2, other, 10)}, turns: []byte{2, 1},
		},
		"nothing that waited the lead is passed": {
			runs: []waitingRun{run(1, one, 0), run(2, one, 2), goingFirst(run(3, one, lead+1))}, turns: []byte{1, 3, 2},
		},
		"a red part stays behind with first": {
			runs: []waitingRun{run(1, one, 0), part(goingFirst(run(2, one, 10)))}, red: true, turns: []byte{1, 2},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := turns{}
			for _, waiting := range table.runs {
				queue.add(waiting)
			}
			if table.red {
				queue.reddened(split, time.Now())
			}
			running := map[uuid.UUID]int{}
			for project, count := range table.running {
				running[project] = count
			}
			// one slot, freed by each run before the next takes it
			var taken []byte
			for range table.runs {
				position, found := queue.turn(running, func(*waitingRun) bool { return true })
				require.True(t, found)
				taken = append(taken, queue.take(position, map[uuid.UUID]int{}).run[0])
			}
			require.Equal(t, table.turns, taken)
		})
	}
}
