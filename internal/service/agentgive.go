package service

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The one way an assignment comes to an agent (B81, B83): every write that gives or renews one
// (a run's, a build's, a unit's, a moved image's) is one of this file's, under the leadership's
// fence; what it committed, like what a read of the record shows, is registered here, where the
// fence and the end are monotonic; and sendHeld is the one way an assign goes out, but for a
// welcome's.
// TestAssignmentsAreGivenInOnePlace keeps it so.

// errPaused is a write not made because the leadership is paused: tried again.
var errPaused = errors.New("the leadership is paused")

// writeAssignment moves the waiting run to running on the agent (RunService.Assign).
func (d *AgentDispatch) writeAssignment(ctx context.Context, run uuid.UUID, agent *dispatchedAgent, taken time.Time) (*model.Run, error) {
	return d.takeRun(ctx, run, AgentTake{
		Agent: agent.key, Session: agent.session, Taken: taken, Digest: d.reportedDigest(agent.key), Policy: d.agentPolicy(agent.key),
		Build: d.buildFor(ctx), Takes: d.takesOf(agent),
	})
}

// takesOf is what the agent takes now, safe to ask without the mutex.
func (d *AgentDispatch) takesOf(agent *dispatchedAgent) func(project string) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return agent.scope.Takes // of the scope as it is now
}

// writeImageMovedOnce is one attempt of the stale's write, fenced and bounded: none while the
// leadership is paused (errPaused), and none once the assignment is not the dispatch's any more
// (errOvertaken).
func (d *AgentDispatch) writeImageMovedOnce(ctx context.Context, key, run uuid.UUID, stale protocol.Stale) (*model.Run, error) {
	writing, release := d.hub.fence(ctx)
	defer release()
	// The fence is taken: only now is it sure that the leadership writes.
	d.mutex.Lock()
	held, paused := d.running[stale.Assignment], d.paused
	ours := held.agent == key && held.fence == stale.Fence
	d.mutex.Unlock()
	switch {
	case !ours:
		return nil, errOvertaken
	case paused:
		return nil, errPaused
	}
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	return d.moveImage(attempt, run, key, stale.Fence, stale.Digests)
}

// createUnit writes a unit's assignment the source hands out, in the source's transaction (ctx's):
// on the agent's current session with its payload, new with fence 1, or the one a unit waiting
// again keeps, under its next fence (B143).
func (d *AgentDispatch) createUnit(ctx context.Context, agent *dispatchedAgent, next NewAssignment) (model.Assignment, error) {
	if err := d.fitUnit(agent, next.Of); err != nil {
		return model.Assignment{}, err
	}
	if next.Of.Last { // asked in the source's transaction, ctx's (B174)
		if err := d.idleIn(ctx, d.takesOf(agent)); err != nil {
			return model.Assignment{}, err
		}
	}
	payload, err := payloadOf(next.Payload)
	if err != nil {
		return model.Assignment{}, err
	}
	assignment := model.Assignment{
		ID: next.Retake, Run: next.Run, Kind: model.AssignmentKindUnit, Unit: next.Unit, Attempt: next.Attempt,
		Agent: agent.key, Session: agent.session, Fence: 1, State: model.AssignmentStateAssigned, Payload: payload,
	}
	write := d.takeAgain
	if next.Retake == uuid.Nil {
		write = d.createAssignment
		if assignment.ID, err = uuid.NewV7(); err != nil {
			return model.Assignment{}, err
		}
	}
	written, err := write(ctx, assignment)
	if err != nil {
		return model.Assignment{}, err
	}
	return *written, nil
}

// superseded says whether the record has moved past the assignment id at fence: the dispatch
// knows a later fence of it, or learnt that fence or a later one ended (markEndedMeanwhile). The
// caller holds the mutex.
func (d *AgentDispatch) superseded(id uuid.UUID, fence int64) bool {
	return d.running[id].fence > fence || d.endedMeanwhile[id] >= fence
}

// over says whether the dispatch learnt, while a read or a write is taken up, that the run ended
// for good; the caller holds the mutex.
func (d *AgentDispatch) over(run uuid.UUID) bool { return d.endedMeanwhile[run] == math.MaxInt64 }

// taken marks a registration while a read of the record is taken up: the read may be from before
// it, so a resume keeps it. The caller holds the mutex.
func (d *AgentDispatch) taken(id uuid.UUID) {
	if d.reading > 0 {
		d.takenMeanwhile[id] = true
		if d.takenAt == nil {
			d.takenAt = map[uuid.UUID]uint64{}
		}
		d.takenAt[id] = d.reads
	}
}

// registerRun makes a command run's assignment the agent's: its owner, track, log copy and
// backstop; false, and nothing changed, for one the record moved past. The caller holds the mutex.
func (d *AgentDispatch) registerRun(run model.Run, key uuid.UUID) bool {
	fence := run.Fence()
	if d.superseded(run.ID, fence) {
		return false
	}
	// Not asked of d.running: a resume sets that aside before it takes the runs again.
	if current := d.copies[run.ID]; current != nil && current.fence < fence {
		d.rebindCopy(run.ID, key, current.fence, fence)
	}
	d.taken(run.ID)
	d.running[run.ID] = dispatched{agent: key, fence: fence, project: run.ProjectID, yields: run.Last}
	if d.commands == nil {
		d.commands = map[uuid.UUID]model.Run{}
	}
	d.commands[run.ID] = run
	d.track(run)
	d.armBackstop(run)
	return true
}

// drop takes back what was registered of an assignment the record shows ended; the caller holds
// the mutex.
func (d *AgentDispatch) drop(id uuid.UUID) {
	if _, registered := d.running[id]; !registered {
		return
	}
	d.disarmBackstop(id)
	d.unwithhold(id)
	delete(d.tracks, id)
	delete(d.running, id)
	delete(d.units, id)
	delete(d.commands, id)
}

// setAside leaves a resume what it has to settle: every assignment the dispatch knew, until the
// record says it still runs or how it ended, but none registered since the resume began. The
// caller holds the mutex.
func (d *AgentDispatch) setAside() {
	for id, held := range d.running {
		if d.takenMeanwhile[id] {
			continue
		}
		held.generation = d.generationOf(id, held.fence)
		d.settling[id] = held
		d.unwithhold(id)
		delete(d.running, id)
		delete(d.units, id)
		delete(d.commands, id)
	}
}

// takeBuild makes a units run's build, just written, the agent's: the dispatch knows the run and
// the build and arms the build's backstop; the caller holds the mutex.
func (d *AgentDispatch) takeBuild(run model.Run) {
	if d.superseded(run.Assignment.ID, run.Assignment.Fence) {
		return // a build that is superseded changes nothing of its run either
	}
	if !d.over(run.ID) { // else it is given up as it is taken
		d.unitRuns[run.ID] = run
	}
	d.takeUnit(*run.Assignment, map[uuid.UUID]model.Run{run.ID: run})
}

// takeUnit makes a held build's or unit's assignment the dispatch's: its owner, its track (its
// delivery so far, and its accepted's sandbox to come, B99) and its backstop, from its run's bound
// (runs are the running runs by id). One whose run is not running any more, or ended while its
// write was out, is given up at once: nothing else would end it. The caller holds the mutex.
func (d *AgentDispatch) takeUnit(assignment model.Assignment, runs map[uuid.UUID]model.Run) {
	// A lower fence never changes what the dispatch has: a read from before the unit was taken
	// again. A higher one may come before the end of the fence before is settled (B143).
	if d.superseded(assignment.ID, assignment.Fence) {
		return
	}
	if held, found := d.running[assignment.ID]; found && held.fence < assignment.Fence {
		d.forgetUnit(assignment.ID, held)
	}
	if current := d.copies[assignment.ID]; current != nil && current.fence < assignment.Fence {
		d.finishCopy(assignment.ID)
	}
	d.taken(assignment.ID)
	d.disarmUnserved(assignment.Run) // an agent has the run: it waits for none (B143)
	d.units[assignment.ID] = assignment
	run, found := runs[assignment.Run]
	if !found { // assigned after the runs were read, and known since its build was written
		run, found = d.unitRuns[assignment.Run]
	}
	// A build and each unit occupy a slot: each counts for its run's project (B139).
	owner := dispatched{agent: assignment.Agent, fence: assignment.Fence, project: run.ProjectID, yields: run.Last}
	d.running[assignment.ID] = owner
	d.claimLog(assignment.ID, owner, assignment.Fence) // before its assign goes out (B128)
	found = found && !d.over(assignment.Run)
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

// deliverLacking sends every assignment the current connection of its agent's session lacks:
// registered while its connection was down, its pause on or its welcome being made. The caller
// holds no mutex.
func (d *AgentDispatch) deliverLacking() {
	d.mutex.Lock()
	ids := slices.SortedFunc(maps.Keys(d.running), func(left, right uuid.UUID) int { return slices.Compare(left[:], right[:]) })
	d.mutex.Unlock()
	for _, id := range ids {
		d.mutex.Lock()
		agent := d.agents[d.running[id].agent]
		_, written := d.writing[id] // its write sends it
		if agent == nil || written {
			d.mutex.Unlock()
			continue
		}
		_, sent, err := d.sendHeld(agent, id)
		if !sent {
			d.mutex.Unlock()
		}
		if err != nil {
			we := wideevent.Begin(d.emitter, "units.deliver")
			we.UUID("assignment.id", id).Failure(err)
			we.Emit()
		}
	}
}

// sendHeld is the one way an assign goes out: of the assignment id the dispatch holds, on its
// agent's current connection where that lacks it, unless the leadership is paused (the pause's
// end delivers it), its run is over or its run's files are not proven yet (heldBack). The caller holds the mutex, which is released if, and only
// if, sent is true.
func (d *AgentDispatch) sendHeld(agent *dispatchedAgent, id uuid.UUID) (seq int64, sent bool, err error) {
	held, found := d.running[id]
	if !found || d.paused || d.withdrawn() || d.agents[held.agent] != agent || agent == nil || agent.greeting {
		return 0, false, nil
	}
	if unit, isUnit := d.units[id]; isUnit {
		run, known := d.unitRuns[unit.Run]
		if !known || d.over(unit.Run) || !agent.lacks(unit) || d.heldBack(agent, id, run) {
			return 0, false, nil
		}
		return d.deliverUnit(agent, run, unit)
	}
	run, known := d.commands[id]
	if !known || run.Fence() != held.fence || agent.delivered.has(id, held.fence) || !run.TakenBy(agent.session) || d.heldBack(agent, id, run) {
		return 0, false, nil
	}
	return d.sendAssign(agent, run), true, nil
}

// deliverUnit sends a build's or unit's assign if the agent's connection is the current one, lacks
// it, and the dispatch still has it under this fence. The caller holds the mutex, which is released
// if, and only if, sent is true.
func (d *AgentDispatch) deliverUnit(agent *dispatchedAgent, run model.Run, assignment model.Assignment) (seq int64, sent bool, err error) {
	held, found := d.running[assignment.ID]
	if d.agents[agent.key] != agent || !agent.lacks(assignment) || !found || held.agent != assignment.Agent || held.fence != assignment.Fence {
		return 0, false, nil
	}
	if !agent.takesProject(run.Project) {
		d.refuse(agent, run.Project, runEnd{run: assignment.ID, fence: assignment.Fence, unit: true})
		return 0, false, nil
	}
	seq, err = d.sendUnit(agent, run, assignment)
	return seq, true, err
}
