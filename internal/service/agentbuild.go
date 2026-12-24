package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// takeUnitRun takes a running units run of a read of the record; false for a run that ended since
// the read. The caller holds the mutex.
func (d *AgentDispatch) takeUnitRun(run model.Run) bool {
	if d.over(run.ID) {
		return false
	}
	if known, found := d.unitRuns[run.ID]; found && run.ImageDigest == "" {
		run.ImageDigest = known.ImageDigest // a read from before the build's end
	}
	d.unitRuns[run.ID] = run
	return true
}

// unitsRunEnded gives up every assignment of a units run still on an agent; the caller holds no
// mutex.
func (d *AgentDispatch) unitsRunEnded(run uuid.UUID, state model.RunState) {
	d.mutex.Lock()
	d.markEndedMeanwhile(run, endedForGood)
	delete(d.unitRuns, run)
	d.disarmUnserved(run)
	var held []model.Assignment
	for _, unit := range d.units {
		if unit.Run == run {
			held = append(held, unit)
		}
	}
	ctx := d.leadingContext()
	d.mutex.Unlock()
	if ctx == nil || len(held) == 0 {
		return
	}
	summary := model.SummaryRunEnded
	if state == model.RunStateCancelled {
		summary = summaryRunCancelled
	}
	go func() {
		for _, unit := range held {
			d.giveUp(ctx, runEnd{run: unit.ID, agent: unit.Agent, fence: unit.Fence, summary: summary})
		}
	}()
}

// endedUnitRuns ends, after a resume, the units runs the dispatch knows that the record no longer
// shows running: they ended in the pause, which tells the dispatch nothing.
func (d *AgentDispatch) endedUnitRuns(ctx context.Context, running []model.Run) []error {
	open := runsByID(running)
	d.mutex.Lock()
	missing := map[uuid.UUID]bool{}
	for run := range d.unitRuns {
		missing[run] = true
	}
	d.mutex.Unlock()
	var failures []error
	for id := range missing {
		if _, found := open[id]; found {
			continue
		}
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		run, err := d.readRun(reading, id)
		cancel()
		switch {
		case err != nil:
			failures = append(failures, err)
		case run.State.Ended():
			d.unitsRunEnded(id, run.State)
		}
	}
	return failures
}
