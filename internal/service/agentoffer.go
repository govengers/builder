package service

import (
	"context"
	"errors"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// The offer of units to an agent's free slots (B123): one call of the source per agent at a time,
// each slot it was offered reserved until the assignment that takes it is counted, or the source
// left it.

// unitOffer is a call of the source that runs for an agent; again: something happened meanwhile
// that may give the agent more units, so it is asked once more.
type unitOffer struct{ again bool }

// offerUnits offers every agent's free slots; the caller holds the mutex.
func (d *AgentDispatch) offerUnits() {
	for _, agent := range d.agents {
		d.offerTo(agent)
	}
}

// offerTo asks the source for the next units of an agent that runs units runs and has free slots;
// the caller holds the mutex. Their slots are held while the call runs, so the queued runs take
// only what it leaves.
func (d *AgentDispatch) offerTo(agent *dispatchedAgent) {
	// held: no slot is allocated, the units' neither (B139). While a units run of another project
	// still ends (B158), the source is not asked: it could make a unit of it.
	if d.source == nil || d.holding || d.endForeignUnitRuns(agent) || !d.runsUnits(agent.key) {
		return
	}
	free := agent.freeSlots()
	if offer := d.offering[agent.key]; offer != nil {
		offer.again = offer.again || free > 0
		return
	}
	if !d.takes(agent) { // units go to their build's agent, whose image is there: no route
		return
	}
	d.offering[agent.key] = &unitOffer{}
	agent.pending += free
	d.inflight[agent.key]++
	go d.nextUnits(d.ctx, agent, free, d.period)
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
// the agent's connection if it is still the current one (else its welcome delivers it). The slots
// the source left go to the queued runs; the source is asked again only if something happened for
// it meanwhile, never because it left slots.
func (d *AgentDispatch) nextUnits(ctx context.Context, agent *dispatchedAgent, free int, period uint64) {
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
	if err != nil {
		we.Failure(err)
		created = d.committed(ctx, created)
	}
	we.Int("units.assigned", len(created))
	if err == nil {
		we.Success()
	}
	d.readImages(ctx, created)
	d.mutex.Lock()
	defer d.mutex.Unlock()
	agent.pending -= free - len(created)
	d.drain(agent.key)
	for _, assignment := range created {
		agent.pending-- // counted by its assign below, under this same hold of the mutex
		if !d.owns(period) {
			continue // paused meanwhile: the resume takes and delivers it from the record (B81)
		}
		d.takeUnit(assignment, d.unitRuns) // a run that ended meanwhile gives its unit up
		run, known := d.unitRuns[assignment.Run]
		if !known {
			continue
		}
		_, sent, err := d.deliverUnit(agent, run, assignment)
		if err != nil {
			wideevent.FromContext(ctx).Err("units.assign_error", err)
		}
		if sent {
			d.mutex.Lock()
		}
	}
	if err != nil {
		d.retryLater()
	}
	offer := d.offering[agent.key]
	delete(d.offering, agent.key) // only now: one call of an agent at a time, its sends included
	if current := d.agents[agent.key]; offer.again && current != nil && d.serving() {
		d.offerTo(current)
	}
	d.assignWaiting()
}

// readImages reads again the runs of the created units whose image the dispatch does not know: a
// build's end writes the digest the build reported to the run (B91), with which its units go out.
// The caller holds no mutex.
func (d *AgentDispatch) readImages(ctx context.Context, created []model.Assignment) {
	for _, assignment := range created {
		d.mutex.Lock()
		run, known := d.unitRuns[assignment.Run]
		d.mutex.Unlock()
		if !known || run.ImageDigest != "" {
			continue
		}
		var read *model.Run
		_, err := retry(ctx, func() error {
			reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
			defer cancel()
			var err error
			read, err = d.readRun(reading, assignment.Run)
			return err
		}, finalError)
		if err != nil {
			continue // gone, or the server stops
		}
		d.mutex.Lock()
		if run, known = d.unitRuns[assignment.Run]; known {
			run.ImageDigest = read.ImageDigest
			d.unitRuns[assignment.Run] = run
		}
		d.mutex.Unlock()
	}
}

// committed reads back the assignments of a call that failed: its commit may have landed and only
// its answer been lost. A read that fails is tried again with backoff until the record answers,
// the agent's offer held meanwhile: an assignment left unread would hold its run without an assign
// or a backstop.
func (d *AgentDispatch) committed(ctx context.Context, created []model.Assignment) []model.Assignment {
	var held []model.Assignment
	for _, assignment := range created {
		var current *model.Assignment
		_, err := retry(ctx, func() error {
			reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
			defer cancel()
			var err error
			current, err = d.readAssignment(reading, assignment.ID)
			return err
		}, func(err error) bool { return errors.Is(err, model.ErrNotFound) }) // rolled back
		if err == nil && current.Held() {
			held = append(held, *current)
		}
	}
	return held
}

// lacks says whether the connection has yet to get the assignment: one of its session it was not
// sent, and does not hold.
func (a *dispatchedAgent) lacks(assignment model.Assignment) bool {
	return assignment.Session == a.session && !a.delivered.has(assignment.ID, assignment.Fence)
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
