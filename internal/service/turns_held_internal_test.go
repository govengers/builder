package service

import (
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/builder/internal/agent/protocol"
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
		"added after the red":           {reddened: []time.Time{time.Now()}, later: []waitingRun{part, other}, next: other.run},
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

// A red report counts until it is written only from the run's own agent, connection and fence, and
// once an end is recorded red, the record alone starts and ends the bound (B139).
func TestAPendingRedReportCountsOnlyWhileItCanBeWritten(t *testing.T) {
	t.Parallel()
	key, part, split := uuid.New(), uuid.New(), uuid.New()
	registered := verdictKey{run: part, agent: key}
	for name, table := range map[string]struct {
		change func(dispatch *AgentDispatch, verdict *pendingVerdict)
		held   bool
	}{
		"reported":      {held: true},
		"green":         {change: func(_ *AgentDispatch, v *pendingVerdict) { v.finished.Outcome.Verdict = "green" }},
		"another fence": {change: func(_ *AgentDispatch, v *pendingVerdict) { v.finished.Fence++ }},
		"another agent": {change: func(dispatch *AgentDispatch, _ *pendingVerdict) {
			dispatch.running[part] = dispatched{agent: uuid.New(), fence: 2, split: split}
		}},
		"replaced":       {change: func(dispatch *AgentDispatch, _ *pendingVerdict) { dispatch.agents[key].generation++ }},
		"disconnected":   {change: func(dispatch *AgentDispatch, _ *pendingVerdict) { delete(dispatch.agents, key) }},
		"no longer runs": {change: func(dispatch *AgentDispatch, _ *pendingVerdict) { delete(dispatch.running, part) }},
		"given up":       {change: func(dispatch *AgentDispatch, _ *pendingVerdict) { delete(dispatch.verdicts, registered) }},
		"being written": {change: func(dispatch *AgentDispatch, _ *pendingVerdict) {
			delete(dispatch.running, part)
			dispatch.writing = map[uuid.UUID]dispatched{part: {agent: key}}
		}},
		"a second red after the bound": {change: func(dispatch *AgentDispatch, _ *pendingVerdict) {
			dispatch.queue.reddened(split, time.Now().Add(-redPartHold))
		}},
		"recorded red within the bound": {held: true, change: func(dispatch *AgentDispatch, _ *pendingVerdict) {
			dispatch.queue.reddened(split, time.Now())
			delete(dispatch.verdicts, registered)
		}},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			verdict := &pendingVerdict{key: key, generation: 1, reported: time.Now(), finished: protocol.Finished{Fence: 2, Outcome: protocol.Outcome{Verdict: "red"}}}
			dispatch := &AgentDispatch{
				agents:   map[uuid.UUID]*dispatchedAgent{key: {key: key, generation: 1}},
				running:  map[uuid.UUID]dispatched{part: {agent: key, fence: 2, split: split}},
				verdicts: map[verdictKey]*pendingVerdict{registered: verdict},
			}
			dispatch.queue.pending = dispatch.pendingRed
			if table.change != nil {
				table.change(dispatch, verdict)
			}

			held := dispatch.queue.held(&waitingRun{split: split}, time.Now())

			require.Equal(t, table.held, held)
		})
	}
}
