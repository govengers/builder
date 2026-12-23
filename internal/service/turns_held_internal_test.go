package service

import (
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/model"
	"github.com/stretchr/testify/require"
)

// A waiting part of a split run with a red part goes behind all other waiting runs, for at most
// redPartHold from the red end (B139).
func TestAPartOfARedSplitRunGoesBehindTheOthersForABoundedTime(t *testing.T) {
	t.Parallel()
	mine, theirs := uuid.New(), uuid.New()
	split := uuid.New()
	old := time.Now().Add(-time.Hour)
	part := waitingRun{run: uuid.New(), project: mine, split: split, queuedAt: old}
	other := waitingRun{run: uuid.New(), project: theirs, queuedAt: old.Add(time.Minute)}
	anyRun := func(*waitingRun) bool { return true }

	for name, table := range map[string]struct {
		reddened []time.Time
		running  map[uuid.UUID]int
		waiting  []waitingRun
		ended    bool // the split run ended after the red
		later    []waitingRun
		next     uuid.UUID
	}{
		"not red, the oldest":    {waiting: []waitingRun{part, other}, next: part.run},
		"red, behind a younger":  {reddened: []time.Time{time.Now()}, waiting: []waitingRun{part, other}, next: other.run},
		"red and alone, at once": {reddened: []time.Time{time.Now()}, waiting: []waitingRun{part}, next: part.run},
		"behind a project that executes more": {
			reddened: []time.Time{time.Now()}, running: map[uuid.UUID]int{theirs: 3}, waiting: []waitingRun{part, other}, next: other.run,
		},
		"added after the red": {reddened: []time.Time{time.Now()}, later: []waitingRun{part, other}, next: other.run},
		"offered with a red": {
			waiting: []waitingRun{{run: part.run, project: mine, split: split, queuedAt: old, redAt: time.Now()}, other}, next: other.run,
		},
		"its split run ended":           {reddened: []time.Time{time.Now()}, ended: true, later: []waitingRun{part, other}, next: part.run},
		"its age again after the bound": {reddened: []time.Time{time.Now().Add(-redPartHold)}, waiting: []waitingRun{part, other}, next: part.run},
		"the first red end counts": {
			reddened: []time.Time{time.Now(), time.Now().Add(-redPartHold)}, waiting: []waitingRun{part, other}, next: part.run,
		},
		"a later red end does not count": {
			reddened: []time.Time{time.Now().Add(-redPartHold), time.Now()}, waiting: []waitingRun{part, other}, next: part.run,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := turns{limits: map[uuid.UUID]int{}}
			for _, waiting := range table.waiting {
				queue.add(waiting)
			}
			for _, at := range table.reddened {
				queue.reddened(split, at)
			}
			if table.ended {
				queue.remove(split)
			}
			for _, waiting := range table.later {
				queue.add(waiting)
			}

			running := map[uuid.UUID]int{}
			maps.Copy(running, table.running)

			next, found := queue.next(running, anyRun)

			require.True(t, found)
			require.Equal(t, table.next, next.run)
		})
	}
}

// A run that waits already takes what a later offer of it says of its split run: the record may
// know a red part the server was not told of.
func TestARepeatedOfferBringsTheRedPartsTime(t *testing.T) {
	t.Parallel()
	split, part, age := uuid.New(), uuid.New(), time.Second
	offered := model.Run{ID: part, ParentRun: &split, SplitRedAge: &age}
	for name, offer := range map[string]func() *turns{
		"agents": func() *turns {
			dispatch := &AgentDispatch{}
			dispatch.queue.add(waitingRun{run: part, split: split})
			dispatch.Offer(offered, time.Now())
			return &dispatch.queue
		},
		"server": func() *turns {
			local := &localAgents{executions: &ExecutionService{}, scheduler: &Scheduler{}}
			local.scheduler.queue.add(waitingRun{run: part, split: split})
			local.Offer(offered, time.Now())
			return &local.scheduler.queue
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			queue := offer()

			require.Len(t, queue.waiting, 1)
			require.True(t, queue.held(&queue.waiting[0], time.Now()))
		})
	}
}
