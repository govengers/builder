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
// an error, of whatever class, rolls the end back (model.DecisionError): nothing is settled, the
// assignment stays held with its backstop, and the end is tried again with the dispatch's backoff. An M3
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
// its run's bound; running are the record's running runs, which give the bounds. One that ended
// since the read is not taken back. The caller holds the mutex.
func (d *AgentDispatch) takeUnitAssignments(held []model.Assignment, running []model.Run) {
	runs := runsByID(running)
	for _, assignment := range held {
		if d.endedMeanwhile[assignment.ID] {
			continue
		}
		d.takeUnit(assignment, runs)
		if _, connected := d.agents[assignment.Agent]; !connected {
			d.armGrace(assignment.Agent)
		}
	}
}

// takeUnit makes a held build's or unit's assignment the dispatch's: its owner, its track (its
// delivery so far, and its accepted's sandbox to come, B99) and its backstop, from its run's bound
// (runs are the running runs by id). One whose run is not running any more is given up at once:
// nothing else would end it. The caller holds the mutex.
func (d *AgentDispatch) takeUnit(assignment model.Assignment, runs map[uuid.UUID]model.Run) {
	if _, held := d.units[assignment.ID]; !held && d.reading > 0 {
		d.takenMeanwhile[assignment.ID] = true
	}
	d.units[assignment.ID] = assignment
	run, found := runs[assignment.Run]
	if !found { // assigned after the runs were read, and known since its build was written
		run, found = d.unitRuns[assignment.Run]
	}
	// A build and each unit occupy a slot: each counts for its run's project (B139).
	d.running[assignment.ID] = dispatched{agent: assignment.Agent, fence: assignment.Fence, project: run.ProjectID}
	if _, tracked := d.tracks[assignment.ID]; !tracked {
		d.tracks[assignment.ID] = &runTrack{launchFrom: run.QueuedAt, delivered: assignment.Delivered, sandbox: assignment.SandboxKind}
	}
	if found {
		d.tracks[assignment.ID].project = run.ProjectID
		d.unitBackstop(assignment, run)
	} else {
		d.armEndIn(assignment.ID, assignment.Agent, assignment.Fence, 0, model.SummaryRunEnded)
	}
}

// runsByID indexes runs by their id.
func runsByID(runs []model.Run) map[uuid.UUID]model.Run {
	byID := make(map[uuid.UUID]model.Run, len(runs))
	for _, run := range runs {
		byID[run.ID] = run
	}
	return byID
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
		d.markEndedMeanwhile(id) // a welcome or a resume that read it held does not take it back
		delete(d.units, id)
		d.dropVerdicts(id)
		d.disarmBackstop(id)
		d.endCopy(id, held)
		delete(d.tracks, id)
		delete(d.running, id)
		if offer := d.offering[key]; offer != nil {
			offer.again = true // the source's answer may be older than this end
		}
	}
	agent := d.agents[key]
	_, running := d.unitRuns[unit.Run]
	build := unit.Kind == model.AssignmentKindBuild && running
	if build { // its binaries serve the run's units: settled once the run ended (the lead's ruling 1)
		d.buildEnded(unit, key, fence)
	}
	withheld := d.withholds(id, fence)
	d.mutex.Unlock()
	if agent != nil && !withheld {
		agent.settle(id, fence, model.RunStateFinished, false) // a build's or unit's promotes no cache of its run
	}
	d.releaseBuild(unit.Run)
	d.assign() // the units the end made ready, or the slot it freed, go out (B123)
}

// readEnd reads how an assignment the dispatch had stands in the record, as a run: an M3 run's is
// its run, with no assignment beside it; a build's or unit's reads as `finished` once it ended,
// else as `running`, with the assignment (B83).
func (d *AgentDispatch) readEnd(ctx context.Context, id uuid.UUID) (*model.Run, *model.Assignment, error) {
	run, err := d.readRun(ctx, id)
	if !errors.Is(err, model.ErrNotFound) || d.readAssignment == nil {
		return run, nil, err
	}
	assignment, err := d.readAssignment(ctx, id)
	if err != nil {
		return nil, nil, err
	}
	state := model.RunStateRunning
	if !assignment.Held() {
		state = model.RunStateFinished
	}
	return &model.Run{ID: id, State: state, FinishedAt: assignment.EndedAt}, assignment, nil
}
