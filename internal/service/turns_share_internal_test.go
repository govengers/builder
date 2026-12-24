package service

import (
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
	"github.com/stretchr/testify/require"
)

// The free slots go to the waiting units and runs as one queue (B139).
func TestTheFreeSlotsAreSharedByWaitingUnitsAndRuns(t *testing.T) {
	t.Parallel()
	first, second, other := uuid.New(), uuid.New(), uuid.New()
	splitRed := uuid.New() // a split run with a red part
	start := time.Date(2026, 12, 23, 1, 0, 0, 0, time.UTC)
	after := func(seconds int) time.Time { return start.Add(time.Duration(seconds) * time.Second) }
	units := func(project uuid.UUID, count, since int) model.WaitingUnits {
		return model.WaitingUnits{Project: project, Units: count, Since: after(since)}
	}
	run := func(project uuid.UUID, queued int) waitingRun {
		return waitingRun{run: uuid.New(), project: project, queuedAt: after(queued)}
	}

	for name, table := range map[string]struct {
		free      int
		executing map[uuid.UUID]int
		limits    map[uuid.UUID]int
		units     []model.WaitingUnits
		runs      []waitingRun
		refused   uuid.UUID // the project whose runs the agent does not take
		shares    map[uuid.UUID]int
	}{
		"one project's units take every slot": {free: 4, units: []model.WaitingUnits{units(first, 10, 0)}, shares: map[uuid.UUID]int{first: 4}},
		"no more than wait":                   {free: 4, units: []model.WaitingUnits{units(first, 2, 0)}, shares: map[uuid.UUID]int{first: 2}},
		"two projects take turns, the older first": {
			free: 5, units: []model.WaitingUnits{units(first, 10, 1), units(second, 10, 0)}, shares: map[uuid.UUID]int{first: 2, second: 3},
		},
		"the project that executes the fewest first": {
			free: 3, executing: map[uuid.UUID]int{first: 2}, units: []model.WaitingUnits{units(first, 10, 0), units(second, 10, 1)},
			shares: map[uuid.UUID]int{first: 1, second: 2},
		},
		"a limit counts what executes": {
			free: 4, executing: map[uuid.UUID]int{first: 1}, limits: map[uuid.UUID]int{first: 2}, units: []model.WaitingUnits{units(first, 10, 0)},
			shares: map[uuid.UUID]int{first: 1},
		},
		"a project at its limit is passed over": {
			free: 3, executing: map[uuid.UUID]int{first: 2}, limits: map[uuid.UUID]int{first: 2},
			units: []model.WaitingUnits{units(first, 10, 0), units(second, 10, 1)}, shares: map[uuid.UUID]int{second: 3},
		},
		"a waiting run keeps its share": {
			free: 4, units: []model.WaitingUnits{units(first, 10, 0)}, runs: []waitingRun{run(second, 1)}, shares: map[uuid.UUID]int{first: 3},
		},
		"the older of a run and units first": {free: 1, units: []model.WaitingUnits{units(first, 10, 1)}, runs: []waitingRun{run(second, 0)}},
		"a waiting part is as old as its split run": {
			free: 1, units: []model.WaitingUnits{units(first, 10, 1)},
			runs: []waitingRun{{run: uuid.New(), project: second, splitQueuedAt: after(0), queuedAt: after(2)}},
		},
		"units before a run as old": {
			free: 1, units: []model.WaitingUnits{units(first, 10, 0)}, runs: []waitingRun{run(second, 0)}, shares: map[uuid.UUID]int{first: 1},
		},
		"units before an older part of a split run with a red part": {
			free: 1, units: []model.WaitingUnits{units(first, 10, 1)},
			runs:   []waitingRun{{run: uuid.New(), project: second, split: splitRed, queuedAt: after(0)}},
			shares: map[uuid.UUID]int{first: 1},
		},
		"a run of the units' project counts in their limit": {
			free: 4, limits: map[uuid.UUID]int{first: 2}, units: []model.WaitingUnits{units(first, 10, 1)}, runs: []waitingRun{run(first, 0)},
			shares: map[uuid.UUID]int{first: 1},
		},
		"a run the agent does not take holds no slot back": {
			free: 2, units: []model.WaitingUnits{units(first, 10, 1)}, runs: []waitingRun{run(other, 0)}, refused: other, shares: map[uuid.UUID]int{first: 2},
		},
		"a first run before the older units of its own project": {
			free: 1, units: []model.WaitingUnits{units(first, 10, 0)}, runs: []waitingRun{goingFirst(run(first, 60))},
		},
		"first units before an older run of their own project": {
			free: 1, units: []model.WaitingUnits{{Project: first, Units: 10, Since: after(60), First: true}}, runs: []waitingRun{run(first, 0)},
			shares: map[uuid.UUID]int{first: 1},
		},
		"a first run takes no turn from another project's older units": {
			free: 1, units: []model.WaitingUnits{units(second, 10, 30)}, runs: []waitingRun{goingFirst(run(first, 60))},
			shares: map[uuid.UUID]int{second: 1},
		},
		"first units take no turn from another project's older run": {
			free: 1, units: []model.WaitingUnits{{Project: first, Units: 10, Since: after(60), First: true}}, runs: []waitingRun{run(second, 30)},
		},
		"a first unit carries no plain ones: each group counts with its own age": {
			free: 3, units: []model.WaitingUnits{
				units(first, 10, 40), units(second, 10, 50), {Project: first, Units: 1, Since: after(60), First: true},
			},
			shares: map[uuid.UUID]int{first: 2, second: 1},
		},
		"a project stands with what it would get, its first run, not with its older units": {
			free: 1, units: []model.WaitingUnits{units(first, 10, 10), units(second, 10, 30)}, runs: []waitingRun{goingFirst(run(first, 60))},
			shares: map[uuid.UUID]int{second: 1},
		},
		"nothing waits":   {free: 2},
		"no slot is free": {units: []model.WaitingUnits{units(first, 1, 0)}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := turns{limits: table.limits}
			for _, waiting := range table.runs {
				queue.add(waiting)
			}
			queue.reddened(splitRed, time.Now())
			executing := map[uuid.UUID]int{}
			for project, count := range table.executing {
				executing[project] = count
			}
			shares := table.shares
			if shares == nil {
				shares = map[uuid.UUID]int{}
			}

			got, granted := queue.share(table.free, executing, table.units,
				func(waiting *waitingRun) bool { return waiting.project != table.refused })

			require.Equal(t, shares, got)
			units := 0
			for _, count := range got {
				units += count
			}
			for _, count := range granted {
				units += count
			}
			require.LessOrEqual(t, units, table.free)
			require.Len(t, queue.waiting, len(table.runs), "it takes nothing")
			require.Len(t, executing, len(table.executing), "and counts nothing")
		})
	}
}
