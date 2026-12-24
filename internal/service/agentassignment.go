package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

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
		if d.superseded(assignment.ID, assignment.Fence) {
			continue // ended since the read
		}
		d.takeUnit(assignment, runs)
		if _, connected := d.agents[assignment.Agent]; !connected {
			d.armAcquiredGrace(assignment.Agent)
		}
	}
}

// readImage reads the run whose build ended: the build's end wrote the digest it ran in to the
// run (B91), with which its units go out and no other. The caller holds no mutex.
func (d *AgentDispatch) readImage(id uuid.UUID) {
	d.mutex.Lock()
	ctx := d.leadingContext()
	d.mutex.Unlock()
	if ctx == nil {
		return
	}
	var read *model.Run
	_, err := retry(ctx, func() error {
		reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
		defer cancel()
		var err error
		read, err = d.readRun(reading, id)
		return err
	}, finalError)
	if err != nil {
		return // gone, or the server stops
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if run, known := d.unitRuns[id]; known && ctx.Err() == nil {
		run.ImageDigest = read.ImageDigest
		d.unitRuns[id] = run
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

// forgetUnit drops what the dispatch holds of a build's or unit's assignment held by held; the
// caller holds the mutex.
func (d *AgentDispatch) forgetUnit(id uuid.UUID, held dispatched) {
	d.dropVerdicts(id)
	d.disarmBackstop(id)
	d.endCopy(id, held)
	delete(d.units, id)
	delete(d.tracks, id)
	d.unwithhold(id)
	delete(d.running, id)
}

// unitEnded settles a build's or unit's assignment of agent key and fence whose end the record
// holds (written now, or before), and forgets it while the dispatch still has a fence of it that
// the row ended shows ended (B83): its run runs on. The settled names the fence the agent knows.
// The end is one this server wrote: its commit was confirmed.
func (d *AgentDispatch) unitEnded(ended model.Assignment, key uuid.UUID, fence int64) {
	d.mutex.Lock()
	d.endUnit(d.period, ended, key, fence)
}

// readUnitEnded is unitEnded for a row that was read, not written, on ctx: it takes nothing of an
// answer that comes too late, that is not confirmed or that comes while a leader with standbys does
// not lead (B162), nor of a row that still shows the agent holding that fence, which must never be
// told to forget it. It says whether it was taken. A confirmation that fails is tried again while
// the leading period lasts: the dispatch would keep the ended unit otherwise.
func (d *AgentDispatch) readUnitEnded(ctx context.Context, ended model.Assignment, key uuid.UUID, fence int64) bool {
	if ended.IsOf(key, fence) || d.late(ctx, key) {
		return false
	}
	period := d.periodSoFar()
	attempts, err := retry(ctx, func() error { return d.confirmRead(ctx, period) }, func(err error) bool { return errors.Is(err, errOvertaken) })
	if attempts > 1 {
		wideevent.FromContext(ctx).Int("agent.confirm_attempts", attempts)
	}
	if err != nil {
		d.late(ctx, key)
		return false
	}
	d.mutex.Lock()
	if d.unled() || d.standbys() && ctx.Err() != nil { // a pause may have come since late
		d.mutex.Unlock()
		d.late(ctx, key)
		return false
	}
	d.endUnit(d.period, ended, key, fence)
	return true
}

// endUnit is unitEnded's work, entered with the mutex held, which it releases.
func (d *AgentDispatch) endUnit(period uint64, ended model.Assignment, key uuid.UUID, fence int64) {
	id, end := ended.ID, endOfAssignment(ended)
	d.markEndedMeanwhile(id, end) // a welcome or a resume that read it held does not take it back
	complete := func() {}
	if log, owed := assignmentLogOf(ended); owed {
		complete = d.owedLocked(log) // before the copy of the unit ends with it
	}
	var built uuid.UUID // the run whose build ended, its image not known here
	// An end of a later fence ends an earlier one the dispatch still has, too.
	var other int64 // a registered fence that goes and is not the one the agent knows
	if held, found := d.running[id]; found && held.agent == key && endMark(held.fence) <= end {
		unit := d.units[id]
		if run, known := d.unitRuns[unit.Run]; known && unit.Kind == model.AssignmentKindBuild && run.ImageDigest == "" {
			built = unit.Run
		}
		d.forgetUnit(id, held)
		if held.fence != fence {
			other = held.fence // nothing is left to settle it later: with this one
		}
	}
	agent := d.agents[key]
	d.mutex.Unlock()
	complete()
	if built != uuid.Nil {
		d.readImage(built) // before the first unit is offered
	}
	if agent != nil {
		// a build's or unit's: its row has no state of a run, so it promotes no cache
		row := &model.Run{ID: id, Assignment: &ended}
		d.tell(agent, period, settledFrame(id, fence, model.RunStateFinished, false), row)
		if other != 0 {
			d.tell(agent, period, settledFrame(id, other, model.RunStateFinished, false), row)
		}
	}
	d.assign() // the units the end made ready, or the slot it freed, go out (B123)
}

// readEnd reads how an assignment the dispatch had stands in the record, as a run, and what the
// row shows ended: an M3 run's is its run; a build's or unit's reads with its assignment, which
// says whose it is, as `finished` once it ended, with the summary, which says whether its agent
// lost it (B89), else as `running`, (B83).
func (d *AgentDispatch) readEnd(ctx context.Context, id uuid.UUID) (current *model.Run, end endMark, err error) {
	run, err := d.readRun(ctx, id)
	if err == nil {
		return run, endOfRun(*run), nil
	}
	if !errors.Is(err, model.ErrNotFound) || d.readAssignment == nil {
		return nil, noEnd, err
	}
	assignment, err := d.readAssignment(ctx, id)
	if err != nil {
		return nil, noEnd, err
	}
	if assignment.Held() {
		return &model.Run{ID: id, State: model.RunStateRunning, Assignment: assignment}, endOfAssignment(*assignment), nil
	}
	ended := &model.Run{ID: id, State: model.RunStateFinished, FinishedAt: assignment.EndedAt, Assignment: assignment, Summary: assignment.Outcome.Summary}
	return ended, endOfAssignment(*assignment), nil // given up, it may be taken again
}
