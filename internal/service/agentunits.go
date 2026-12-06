package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The units runs on the agents (W11, B120, B123): a units run's first assignment is its build,
// written with the run's move to running on the agent that has the slot; every later assignment
// of the run, its units, goes to that agent, as the source hands them out (Next), and the build is
// settled last, once the run ended (the lead's ruling 1).

// summaryRunCancelled is the give-up of a cancelled units run's unit on its agent.
const summaryRunCancelled = "the run was cancelled"

// buildFor answers a units run's build payload, from the source, for an assignment's write: nil
// without a source, so such a run is refused (and waits) rather than built without its plan.
func (d *AgentDispatch) buildFor(ctx context.Context) func(run model.Run) (json.RawMessage, error) {
	if d.source == nil {
		return nil
	}
	return func(run model.Run) (json.RawMessage, error) {
		build, err := d.source.BuildOf(ctx, run)
		if err != nil {
			return nil, fmt.Errorf("the build of run %s: %w", run.ID, err)
		}
		return payloadOf(build)
	}
}

// takeBuild makes a units run's build, just written, the agent's: the dispatch knows the run and
// the build and arms the build's backstop; the caller holds the mutex.
func (d *AgentDispatch) takeBuild(run model.Run) {
	build := *run.Assignment
	d.unitRuns[run.ID] = run
	d.units[build.ID] = build
	d.running[build.ID] = dispatched{agent: build.Agent, fence: build.Fence}
	d.trackAssignment(build, run)
	d.armUnitBackstop(build, run)
}

// trackAssignment keeps what a build's or unit's launch says, as track does a run's; the caller
// holds the mutex.
func (d *AgentDispatch) trackAssignment(assignment model.Assignment, run model.Run) {
	if _, tracked := d.tracks[assignment.ID]; !tracked {
		d.tracks[assignment.ID] = &runTrack{launchFrom: run.QueuedAt, delivered: assignment.Delivered}
	}
}

// unitFrame is the `assign` of a build or a unit (B123, B130): its run's tree, image and manifest,
// and its own kind and payload; the error of a payload its row does not hold as written.
func unitFrame(run model.Run, assignment model.Assignment, seq, logBytes int64) (protocol.Assign, error) {
	frame := assignFrame(run, seq, logBytes)
	frame.Assignment, frame.Fence, frame.Command = assignment.ID, assignment.Fence, nil
	switch assignment.Kind {
	case model.AssignmentKindBuild:
		var build protocol.BuildAssignment
		if err := json.Unmarshal(assignment.Payload, &build); err != nil {
			return protocol.Assign{}, fmt.Errorf("the build payload of %s: %w", assignment.ID, err)
		}
		frame.Kind, frame.Build = protocol.KindBuild, &build
	case model.AssignmentKindUnit:
		var unit protocol.UnitAssignment
		if err := json.Unmarshal(assignment.Payload, &unit); err != nil {
			return protocol.Assign{}, fmt.Errorf("the unit payload of %s: %w", assignment.ID, err)
		}
		frame.Kind, frame.Unit, frame.Timeout = protocol.KindUnit, &unit, unit.TimeoutSeconds
	default:
		return protocol.Assign{}, fmt.Errorf("assignment %s is a %s: %w", assignment.ID, assignment.Kind, model.ErrInvalid)
	}
	return frame, nil
}

// sendUnit numbers a build's or unit's assign with the agent's next sequence, marks it delivered
// and sends it, as sendAssign does a run's; the caller holds the mutex, which it releases.
func (d *AgentDispatch) sendUnit(agent *dispatchedAgent, run model.Run, assignment model.Assignment) (int64, error) {
	frame, err := unitFrame(run, assignment, agent.seq+1, d.copySizeLocked(assignment.ID))
	if err != nil {
		d.mutex.Unlock()
		return 0, err
	}
	agent.seq++
	agent.assigned = append(agent.assigned, agent.seq)
	agent.delivered[assignment.ID] = true
	agent.sending.Lock()
	d.mutex.Unlock()
	defer agent.sending.Unlock()
	agent.sendLocked(frame)
	return frame.Seq, nil
}

// unitBackstop arms a unit's backstop from its payload's timeout and its sandbox's grace (B85,
// B123); a build's from its run's; the caller holds the mutex.
func (d *AgentDispatch) unitBackstop(assignment model.Assignment, run model.Run) {
	if assignment.Kind != model.AssignmentKindUnit {
		d.armUnitBackstop(assignment, run)
		return
	}
	var unit protocol.UnitAssignment
	timeout := run.AssignmentBound(model.AssignmentKindUnit)
	if json.Unmarshal(assignment.Payload, &unit) == nil && unit.TimeoutSeconds > 0 {
		timeout = time.Duration(unit.TimeoutSeconds)*time.Second + model.UnitSandboxGrace
	}
	bound := backstopBefore + timeout + backstopAfter
	d.armBackstopIn(assignment.ID, assignment.Agent, assignment.Fence, time.Until(assignment.AssignedAt.Add(bound)))
}

// offerUnits asks the source for the next units of every agent that runs units runs and has free
// slots (B123), one call per agent at a time; the caller holds the mutex. Their slots are held
// while the call runs, so the queued runs take only what it leaves.
func (d *AgentDispatch) offerUnits() {
	if d.source == nil {
		return
	}
	for _, agent := range d.agents {
		free := agent.freeSlots()
		if free <= 0 || d.offering[agent.key] || !d.runsUnits(agent.key) {
			continue
		}
		if _, forgetting := d.forgetting[agent.key]; forgetting {
			continue
		}
		d.offering[agent.key] = true
		agent.pending += free
		d.inflight[agent.key]++
		go d.nextUnits(d.ctx, agent, free)
	}
}

// runsUnits says whether a running units run is pinned to the agent; the caller holds the mutex.
func (d *AgentDispatch) runsUnits(key uuid.UUID) bool {
	for _, run := range d.unitRuns {
		if run.AgentID != nil && *run.AgentID == key {
			return true
		}
	}
	return false
}

// nextUnits takes the source's next units of the agent: each assignment is created in the source's
// transaction, then, once it committed, made the agent's, its backstop armed and its assign sent on
// the agent's connection if it is still the current one (else its welcome delivers it).
func (d *AgentDispatch) nextUnits(ctx context.Context, agent *dispatchedAgent, free int) {
	we := wideevent.Begin(d.emitter, "units.assign")
	defer we.Emit()
	we.UUID("agent.key", agent.key).Int("agent.free", free)
	var created []model.Assignment
	writing, release := d.hub.fence(ctx)
	bounded, cancel := context.WithTimeout(writing, d.attemptTimeout)
	err := d.source.Next(bounded, agent.key, free, func(ctx context.Context, next NewAssignment) (model.Assignment, error) {
		assignment, err := d.createUnit(ctx, agent, next)
		if err == nil {
			created = append(created, assignment)
		}
		return assignment, err
	})
	cancel()
	release()
	d.mutex.Lock()
	delete(d.offering, agent.key)
	agent.pending -= free
	d.drain(agent.key)
	if err != nil {
		d.mutex.Unlock()
		we.Failure(err)
		d.mutex.Lock()
		d.retryLater()
		d.mutex.Unlock()
		return
	}
	we.Int("units.assigned", len(created)).Success()
	for _, assignment := range created {
		run, known := d.unitRuns[assignment.Run]
		d.units[assignment.ID] = assignment
		d.running[assignment.ID] = dispatched{agent: agent.key, fence: assignment.Fence}
		if !known {
			continue
		}
		d.trackAssignment(assignment, run)
		d.unitBackstop(assignment, run)
		if d.agents[agent.key] != agent || agent.delivered[assignment.ID] {
			continue
		}
		if _, err := d.sendUnit(agent, run, assignment); err != nil {
			wideevent.FromContext(ctx).Err("units.assign_error", err)
		}
		d.mutex.Lock()
	}
	d.mutex.Unlock()
	d.assign() // the slots the source left go to the queued runs
}

// createUnit writes a unit's assignment the source hands out, in the source's transaction (ctx's):
// on the agent's current session, fence 1, with its payload.
func (d *AgentDispatch) createUnit(ctx context.Context, agent *dispatchedAgent, next NewAssignment) (model.Assignment, error) {
	payload, err := payloadOf(next.Payload)
	if err != nil {
		return model.Assignment{}, err
	}
	id, err := uuid.NewV7()
	if err != nil {
		return model.Assignment{}, err
	}
	created, err := d.createAssignment(ctx, model.Assignment{
		ID: id, Run: next.Run, Kind: model.AssignmentKindUnit, Unit: next.Unit, Attempt: next.Attempt,
		Agent: agent.key, Session: agent.session, Fence: 1, State: model.AssignmentStateAssigned, Payload: payload,
	})
	if err != nil {
		return model.Assignment{}, err
	}
	return *created, nil
}

// buildEnded keeps a units run's build, whose end the record holds, unsettled on its agent until
// the run ended (the lead's ruling 1): its binaries serve every unit; the caller holds the mutex.
func (d *AgentDispatch) buildEnded(build model.Assignment, key uuid.UUID, fence int64) {
	d.withheld[build.Run] = withheldBuild{id: build.ID, agent: key, fence: fence}
}

// withheldBuild is a units run's build whose settled waits for its run's end.
type withheldBuild struct {
	id, agent uuid.UUID
	fence     int64
}

// unitsRunEnded settles a units run's build once the run ended, and gives up every unit of it still
// on the agent: a cancel's (B123), decided as given up; the caller holds no mutex.
func (d *AgentDispatch) unitsRunEnded(run uuid.UUID, state model.RunState) {
	d.mutex.Lock()
	build, withheld := d.withheld[run]
	delete(d.withheld, run)
	delete(d.unitRuns, run)
	var held []model.Assignment
	for _, unit := range d.units {
		if unit.Run == run {
			held = append(held, unit)
		}
	}
	agent := d.agents[build.agent]
	ctx := d.ctx
	d.mutex.Unlock()
	if withheld && agent != nil {
		agent.settle(build.id, build.fence, model.RunStateFinished)
	}
	if ctx == nil || len(held) == 0 {
		return
	}
	go func() {
		for _, unit := range held {
			d.giveUp(ctx, runEnd{run: unit.ID, agent: unit.Agent, fence: unit.Fence, summary: summaryRunCancelled})
		}
	}()
}

// agentLost tells the source that every assignment of a lost agent was given up (B85, B86); its
// failure waits for the next start or resume, which tells it again.
func (d *AgentDispatch) agentLost(ctx context.Context, key uuid.UUID) {
	if d.source == nil {
		return
	}
	attempt, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	if err := d.source.AgentLost(attempt, key); err != nil && !errors.Is(err, context.Canceled) {
		we := wideevent.Begin(d.emitter, "units.agent_lost")
		we.UUID("agent.key", key).Bool("degraded", true).Failure(err)
		we.Emit()
	}
}

// pinned arms, at a start or a resume, the grace of every agent that has queued units pinned to it
// and no connection (B85), so a lost one is told lost although it holds nothing; the caller holds
// the mutex.
func (d *AgentDispatch) pinned(agents []uuid.UUID) {
	for _, key := range agents {
		if _, connected := d.agents[key]; !connected {
			if _, armed := d.graces[key]; !armed {
				d.armGrace(key)
			}
		}
	}
}

// pinnedAgents reads the agents that have queued units pinned to them (the source's), none without
// a source.
func (d *AgentDispatch) pinnedAgents(ctx context.Context) ([]uuid.UUID, error) {
	if d.source == nil {
		return nil, nil
	}
	return d.source.PinnedAgents(ctx)
}

// keepsBuild says whether an assignment an agent holds is a build that ended while its units run
// still runs: its settled waits for the run's end (the lead's ruling 1), which the dispatch now
// knows to send.
func (d *AgentDispatch) keepsBuild(ctx context.Context, key uuid.UUID, held model.HeldRun) (bool, error) {
	if d.readAssignment == nil {
		return false, nil
	}
	build, err := d.readAssignment(ctx, held.Run)
	switch {
	case errors.Is(err, model.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	case build.Kind != model.AssignmentKindBuild || build.Held() || build.Agent != key || build.Fence != held.Fence:
		return false, nil
	}
	run, err := d.readRun(ctx, build.Run)
	if err != nil || run.State.Ended() {
		return false, err
	}
	d.mutex.Lock()
	d.withheld[build.Run] = withheldBuild{id: build.ID, agent: key, fence: build.Fence}
	d.mutex.Unlock()
	return true, nil
}

// redeliverUnits takes the agent's builds and units as its own, as redeliver does its runs, and
// answers the ones its welcome delivers again as they were assigned (B86): those of its session it
// does not hold, none a hello decision ends, none the record ended meanwhile; the caller holds the
// mutex.
func (d *AgentDispatch) redeliverUnits(agent *dispatchedAgent, hello model.AgentConnection, running []model.Run, units []model.Assignment, actions helloActions) []protocol.Assign {
	runs := map[uuid.UUID]model.Run{}
	for _, run := range running {
		if run.IsUnits() && !d.endedMeanwhile[run.ID] {
			runs[run.ID] = run
			d.unitRuns[run.ID] = run
		}
	}
	assignments := []protocol.Assign{}
	for _, unit := range units {
		if d.endedMeanwhile[unit.ID] || d.endedMeanwhile[unit.Run] {
			continue
		}
		d.units[unit.ID] = unit
		d.running[unit.ID] = dispatched{agent: agent.key, fence: unit.Fence}
		if actions.excluded[unit.ID] {
			agent.delivered[unit.ID] = true
		}
		run, known := runs[unit.Run]
		if !known || unit.Session != hello.Session || agent.delivered[unit.ID] {
			continue
		}
		if frame, err := unitFrame(run, unit, 0, d.copySizeLocked(unit.ID)); err == nil {
			assignments = append(assignments, frame)
		}
		agent.delivered[unit.ID] = true
	}
	return assignments
}
