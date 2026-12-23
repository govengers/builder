package service

import (
	"context"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// A units run's build (B120, B123) holds the binaries its units run, so its `settled`, at which the
// agent removes them, is the run's last: the dispatch withholds it from the build's end until the
// run ended and no unit of it is left on an agent (the lead's ruling 1). Every `settled` of an
// assignment asks withholds first, and every read of the record that shows a running units run
// takes it with takeUnitRun, so a start, a resume and a welcome withhold as the build's end did.

// withheldBuild is a units run's build whose settled waits.
type withheldBuild struct {
	id, agent uuid.UUID
	fence     int64
}

// takeBuild makes a units run's build, just written, the agent's: the dispatch knows the run and
// the build and arms the build's backstop; the caller holds the mutex.
func (d *AgentDispatch) takeBuild(run model.Run) {
	d.unitRuns[run.ID] = run
	d.takeUnit(*run.Assignment, map[uuid.UUID]model.Run{run.ID: run})
}

// takeUnitRun takes a running units run of a read of the record, with its build withheld if that
// ended with its verdict; false for a run that ended since the read. The caller holds the mutex.
func (d *AgentDispatch) takeUnitRun(run model.Run) bool {
	if d.endedMeanwhile[run.ID] {
		return false
	}
	if known, found := d.unitRuns[run.ID]; found && run.ImageDigest == "" {
		run.ImageDigest = known.ImageDigest // a read from before the build's end
	}
	d.unitRuns[run.ID] = run
	if build := run.Assignment; build != nil && build.State == model.AssignmentStateFinished {
		d.buildEnded(*build, build.Agent, build.Fence)
	}
	return true
}

// buildEnded withholds a units run's build whose end the record holds; the caller holds the mutex.
func (d *AgentDispatch) buildEnded(build model.Assignment, key uuid.UUID, fence int64) {
	d.withheld[build.Run] = withheldBuild{id: build.ID, agent: key, fence: fence}
}

// withholds says whether the assignment of this fence is a build whose settled waits; the caller
// holds the mutex.
func (d *AgentDispatch) withholds(id uuid.UUID, fence int64) bool {
	for _, build := range d.withheld {
		if build.id == id && build.fence == fence {
			return true
		}
	}
	return false
}

// withholdsForUnits withholds the settled of an ended build whose run still has a unit on an agent
// or to settle, and says so: releaseBuild sends it after the last. The caller holds no mutex.
func (d *AgentDispatch) withholdsForUnits(build model.Assignment, key uuid.UUID, fence int64) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !d.holdsUnitOf(build.Run) {
		return false
	}
	d.buildEnded(build, key, fence)
	return true
}

// releaseBuild settles the run's withheld build once nothing may need its binaries: the run ended
// and no unit of it is left on an agent. The caller holds no mutex.
func (d *AgentDispatch) releaseBuild(run uuid.UUID) {
	d.mutex.Lock()
	build, withheld := d.withheld[run]
	_, running := d.unitRuns[run]
	if !withheld || running || d.holdsUnitOf(run) {
		d.mutex.Unlock()
		return
	}
	delete(d.withheld, run)
	agent := d.agents[build.agent]
	d.mutex.Unlock()
	if agent != nil { // else its next welcome settles it
		agent.settle(build.id, build.fence, model.RunStateFinished, false)
	}
}

// holdsUnitOf says whether the dispatch has an assignment of the run on an agent, or a unit of it
// whose end it has yet to settle; the caller holds the mutex.
func (d *AgentDispatch) holdsUnitOf(run uuid.UUID) bool {
	for _, unit := range d.units {
		if unit.Run == run {
			return true
		}
	}
	for _, unitRun := range d.settlingUnits {
		if unitRun == run {
			return true
		}
	}
	return false
}

// unitsRunEnded gives up every assignment of a units run still on an agent, and releases its build
// once none is left; the caller holds no mutex.
func (d *AgentDispatch) unitsRunEnded(run uuid.UUID, state model.RunState) {
	d.mutex.Lock()
	delete(d.unitRuns, run)
	delete(d.endingForeign, run)
	var held []model.Assignment
	for _, unit := range d.units {
		if unit.Run == run {
			held = append(held, unit)
		}
	}
	ctx := d.ctx
	d.mutex.Unlock()
	d.releaseBuild(run)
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
	for run := range d.withheld {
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
