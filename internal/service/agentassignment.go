package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// AssignmentDecider decides what a build's or unit's end means for its run (W11, PR 4): called in
// the transaction that writes the assignment's end, after its guarded write, with the ended
// assignment and the payload of the unitResults its finished named (nil for a give-up, and for a
// build or unit that never exited). ctx carries that transaction, so the decider's writes join it;
// an error rolls the end back, and the verdict is tried again with the dispatch's backoff. An M3
// command's end is its run's move and decides nothing here.
type AssignmentDecider interface {
	Decided(ctx context.Context, ended model.Assignment, results json.RawMessage) error
}

// decidedOf is the decision of an assignment's end with results, nil without a decider.
func (d *AgentDispatch) decidedOf(results json.RawMessage) func(ctx context.Context, ended model.Assignment) error {
	if d.source == nil {
		return nil
	}
	return func(ctx context.Context, ended model.Assignment) error {
		return d.source.Decided(ctx, ended, results)
	}
}

// unitAssignment answers the build's or unit's assignment the dispatch knows by id: false for an M3
// run's, whose end is its run's move.
func (d *AgentDispatch) unitAssignment(id uuid.UUID) (model.Assignment, bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	held, found := d.units[id]
	return held, found
}

// takeUnitAssignments learns, at the start of a leading period, the builds' and units' assignments
// agents hold by the record (B85): each is the dispatch's to settle, with its backstop armed from
// its run's bound; running are the record's running runs, which give the bounds. The caller holds
// the mutex.
func (d *AgentDispatch) takeUnitAssignments(held []model.Assignment, running []model.Run) {
	runs := make(map[uuid.UUID]model.Run, len(running))
	for _, run := range running {
		runs[run.ID] = run
	}
	for _, assignment := range held {
		d.units[assignment.ID] = assignment
		d.running[assignment.ID] = dispatched{agent: assignment.Agent, fence: assignment.Fence}
		if run, found := runs[assignment.Run]; found {
			d.armUnitBackstop(assignment, run)
		}
		if _, connected := d.agents[assignment.Agent]; !connected {
			d.armGrace(assignment.Agent)
		}
	}
}

// armUnitBackstop arms a build's or unit's backstop (B85): its assignment plus 15 minutes, its
// bound (a unit's timeout and its sandbox's grace, a build's recipe timeout) and 5 minutes; the
// caller holds the mutex.
func (d *AgentDispatch) armUnitBackstop(assignment model.Assignment, run model.Run) {
	bound := backstopBefore + run.AssignmentBound(assignment.Kind) + backstopAfter
	d.armBackstopIn(assignment.ID, assignment.Agent, assignment.Fence, time.Until(assignment.AssignedAt.Add(bound)))
}

// unitEnded settles a build's or unit's assignment of agent key and fence whose end the record
// holds (written now, or before), and forgets it while the dispatch still has that fence of it
// (B83): its run runs on.
func (d *AgentDispatch) unitEnded(id, key uuid.UUID, fence int64) {
	d.mutex.Lock()
	unit := d.units[id]
	if held, found := d.running[id]; found && held.agent == key && held.fence == fence {
		delete(d.units, id)
		d.dropVerdicts(id)
		d.disarmBackstop(id)
		d.endCopy(id, held)
		delete(d.tracks, id)
		delete(d.running, id)
	}
	agent := d.agents[key]
	_, running := d.unitRuns[unit.Run]
	build := unit.Kind == model.AssignmentKindBuild && running
	if build { // its binaries serve the run's units: settled once the run ended (the lead's ruling 1)
		d.buildEnded(unit, key, fence)
	}
	d.mutex.Unlock()
	if agent != nil && !build {
		agent.settle(id, fence, model.RunStateFinished)
	}
	d.assign() // the units the end made ready, or the slot it freed, go out (B123)
}

// readEnd reads how an assignment the dispatch had stands in the record, as a run: an M3 run's is
// its run; a build's or unit's reads as `finished` once it ended, else as `running` (B83).
func (d *AgentDispatch) readEnd(ctx context.Context, id uuid.UUID) (*model.Run, error) {
	run, err := d.readRun(ctx, id)
	if !errors.Is(err, model.ErrNotFound) || d.readAssignment == nil {
		return run, err
	}
	assignment, err := d.readAssignment(ctx, id)
	if err != nil {
		return nil, err
	}
	state := model.RunStateRunning
	if !assignment.Held() {
		state = model.RunStateFinished
	}
	return &model.Run{ID: id, State: state, FinishedAt: assignment.EndedAt}, nil
}
