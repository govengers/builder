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
			err = fmt.Errorf("the build of run %s: %w", run.ID, err)
			if errors.Is(err, ErrRunEnded) {
				return nil, err
			}
			return nil, &planningError{cause: err}
		}
		return payloadOf(build)
	}
}

// planningError is the source's failure to answer a build. It matches no condition of the model,
// whatever its cause: a dependency the planning misses is not the run having moved, and the run
// stays queued to be tried again.
type planningError struct{ cause error }

func (e *planningError) Error() string { return "the planning failed: " + e.cause.Error() }

// planningFailed says whether an assignment's write failed in the run's planning: the failure is
// the run's, unlike the record's, which every run meets alike.
func planningFailed(err error) bool {
	var failed *planningError
	return errors.As(err, &failed)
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
	agent.delivered[assignment.ID] = assignment.Fence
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

// agentLost tells the source that every assignment of a lost agent was given up (B85, B86), tried
// again with backoff while the loss stands: each attempt under the leadership's fence and, for a
// grace's end, the agent's lock, so no hello completes between its check and its write. A pause or
// a stop ends it: the next start or resume tells it again.
func (d *AgentDispatch) agentLost(ctx context.Context, end runEnd) {
	if d.source == nil {
		return
	}
	errStopped := errors.New("stopped: superseded, paused, or the agent is back")
	attempts, err := retry(ctx, func() error {
		return d.whileLost(ctx, end, errStopped, d.source.AgentLost)
	}, func(err error) bool { return errors.Is(err, errStopped) })
	if err != nil && !errors.Is(err, errStopped) && !errors.Is(err, context.Canceled) {
		we := wideevent.Begin(d.emitter, "units.agent_lost")
		we.UUID("agent.key", end.agent).Int("units.lost_attempts", attempts).Bool("degraded", true).Failure(err)
		we.Emit()
	}
}

// whileLost is one attempt of agentLost.
func (d *AgentDispatch) whileLost(ctx context.Context, end runEnd, errStopped error, lost func(context.Context, uuid.UUID) error) error {
	if end.absent {
		unlockKey, err := d.hub.lockKey(ctx, end.agent)
		if err != nil {
			return err
		}
		defer unlockKey()
	}
	if !d.stillValid(end.valid) {
		return errStopped
	}
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	return lost(attempt, end.agent)
}

// pinned arms, at a start or a resume, the grace of every agent that has queued units pinned to it
// and no connection (B85), so a lost one is told lost although it holds nothing; the caller holds
// the mutex.
func (d *AgentDispatch) pinned(agents []uuid.UUID) {
	for _, key := range agents {
		if _, connected := d.agents[key]; !connected {
			d.armGrace(key) // anew: one armed before a pause ran out in it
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

// redeliverUnits takes the agent's builds and units as its own, as redeliver does its runs, and
// answers the ones its welcome delivers again as they were assigned (B86): those of its session it
// does not hold, none a hello decision ends, none the record ended meanwhile; the caller holds the
// mutex.
func (d *AgentDispatch) redeliverUnits(agent *dispatchedAgent, hello model.AgentConnection, running []model.Run, units []model.Assignment, actions helloActions) []protocol.Assign {
	runs := map[uuid.UUID]model.Run{}
	for _, run := range running {
		if run.IsUnits() && d.takeUnitRun(run) {
			runs[run.ID] = run
		}
	}
	assignments := []protocol.Assign{}
	for _, unit := range units {
		if d.endedMeanwhile[unit.ID] || d.endedMeanwhile[unit.Run] {
			continue
		}
		d.takeUnit(unit, runs)
		if actions.excluded[unit.ID] {
			agent.delivered[unit.ID] = unit.Fence
		}
		run, known := runs[unit.Run]
		if !known || !agent.lacks(unit) {
			continue
		}
		if frame, err := unitFrame(run, unit, 0, d.copySizeLocked(unit.ID)); err == nil {
			assignments = append(assignments, frame)
		}
		agent.delivered[unit.ID] = unit.Fence
	}
	return assignments
}
