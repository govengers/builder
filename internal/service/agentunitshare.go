package service

import (
	"context"
	"maps"
	"math"
	"slices"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// The units' side of the turns (B139): how one call of the source shares an agent's slots between
// the projects' waiting units and the queued runs.

// unitSlots are what one call of the source is made for: the agent's free slots, the runs whose
// units it may take, and the leading period that reserved them. reserved are those the call still
// holds as the agent's pending, offered the units of each project they stand for.
type unitSlots struct {
	free     int
	runs     map[uuid.UUID]bool
	period   uint64
	agent    *dispatchedAgent
	reserved int
	offered  map[uuid.UUID]int
	// unused are the projects of which the call gave a held slot back without a unit taking it.
	unused map[uuid.UUID]bool
}

// handOut asks the source for units round by round, each round within the shares of the slots the
// agent then has free, until no share is left, the period is over or the source fails; a project
// that leaves its share unused has no more for it. take gets what each call committed; a call that
// failed answers what it had created.
func (d *AgentDispatch) handOut(ctx context.Context, slots *unitSlots, take func([]model.Assignment)) ([]model.Assignment, error) {
	if !d.owned(slots.period) {
		return nil, nil
	}
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	waiting, err := d.source.Waiting(reading, slices.Collect(maps.Keys(slots.runs)))
	if err != nil {
		return nil, err
	}
	for d.owned(slots.period) {
		quota := d.splitSlots(slots, waiting)
		if len(quota) == 0 {
			break
		}
		var created []model.Assignment
		handed, err := d.next(ctx, slots.agent, slots.runs, quota, &created)
		if err != nil {
			return created, err
		}
		take(created)
		takeUnits(waiting, handed)
		waiting = slices.DeleteFunc(waiting, func(units model.WaitingUnits) bool { return handed[units.Project] < quota[units.Project] })
	}
	return nil, nil
}

// splitSlots gives back what the call still holds of the agent's slots and shares those free now
// between the waiting units and the queued runs the agent would take (B139): it answers each
// project's units, keeps their slots reserved, and gives the queued runs theirs at once: no more
// runs than the share counted, then it shares again, so a run that goes to another agent after all
// leaves its slot to whose turn it is then, never to a younger run ahead of a unit.
func (d *AgentDispatch) splitSlots(slots *unitSlots, waiting []model.WaitingUnits) map[uuid.UUID]int {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.release(slots)
	agent := slots.agent
	quota := map[uuid.UUID]int{}
	if d.agents[agent.key] != agent || !d.owns(slots.period) || d.holding {
		d.assignWaiting()
		return quota
	}
	for {
		var more map[uuid.UUID]int
		runs := map[uuid.UUID]int{} // never nil: assignGranted takes any number then
		if d.takes(agent) {
			routes, executing := d.imageRoutes(), d.executingByProject()
			spare := d.spareFor(agent, executing)
			d.queue.yielding, d.queue.bounded, d.queue.spare = d.yieldingByProject(), true, spare
			more, runs = d.queue.share(agent.freeSlots(), executing, without(waiting, quota), func(run *waitingRun) bool {
				if run.yields && spare <= 0 || !d.mayGo(run) {
					return false
				}
				taker, _ := d.route(run, routes)
				return taker == agent
			})
			d.queue.bounded = false
		}
		for project, count := range more {
			quota[project] += count
			slots.reserved += count
			agent.pending += count
			d.countOffered(slots, project, count)
		}
		if d.assignGranted(runs) == 0 && len(more) == 0 {
			d.turnAway(slots, without(waiting, quota))
			return quota
		}
	}
}

// turnAway notes the call's agent, while it has a slot left, for each project whose maximum left
// some of its waiting units, reached only with places other calls hold and no unit has taken yet
// (B139); not an agent already offered such a place since the last assign(). The caller holds the
// mutex.
func (d *AgentDispatch) turnAway(slots *unitSlots, left []model.WaitingUnits) {
	if slots.agent.freeSlots() == 0 || d.offeredAnew[slots.agent.key] {
		return
	}
	executing := d.executingByProject()
	for _, units := range left {
		limit, bounded := d.queue.limits[units.Project]
		if !bounded || units.Units <= 0 || executing[units.Project] < limit || d.offered[units.Project] <= slots.offered[units.Project] {
			continue
		}
		if d.turnedAway == nil {
			d.turnedAway = map[uuid.UUID]map[uuid.UUID]bool{}
		}
		if d.turnedAway[units.Project] == nil {
			d.turnedAway[units.Project] = map[uuid.UUID]bool{}
		}
		d.turnedAway[units.Project][slots.agent.key] = true
	}
}

// offerAnew offers the places the call gave back unused to the agents their project's maximum
// turned away (B139): each of them once, and never the call's own agent. An agent so offered is not
// noted again until the next assign(), so calls that get nothing do not offer each other in turn.
// The caller holds the mutex.
func (d *AgentDispatch) offerAnew(slots *unitSlots) {
	if !d.serving() {
		return
	}
	for project := range slots.unused {
		for key := range d.turnedAway[project] {
			if key == slots.agent.key {
				continue
			}
			delete(d.turnedAway[project], key)
			if agent := d.agents[key]; agent != nil {
				if d.offeredAnew == nil {
					d.offeredAnew = map[uuid.UUID]bool{}
				}
				d.offeredAnew[key] = true
				d.offerTo(agent)
			}
		}
	}
}

// forgetTurnedAway drops what the maximums turned away for an agent whose connection is gone; the
// caller holds the mutex.
func (d *AgentDispatch) forgetTurnedAway(key uuid.UUID) {
	for _, turned := range d.turnedAway {
		delete(turned, key)
	}
}

// without is waiting less the units quota already holds a slot for.
func without(waiting []model.WaitingUnits, quota map[uuid.UUID]int) []model.WaitingUnits {
	left := slices.Clone(waiting)
	takeUnits(left, quota)
	return left
}

// release gives back the slots the call holds; the caller holds the mutex.
func (d *AgentDispatch) release(slots *unitSlots) {
	for project, count := range slots.offered {
		d.countOffered(slots, project, -count)
		if slots.unused == nil {
			slots.unused = map[uuid.UUID]bool{}
		}
		slots.unused[project] = true
	}
	slots.agent.pending -= slots.reserved
	slots.reserved = 0
}

// countOffered adds to the units of a project the call holds slots for; the caller holds the mutex.
func (d *AgentDispatch) countOffered(slots *unitSlots, project uuid.UUID, count int) {
	if d.offered == nil {
		d.offered = map[uuid.UUID]int{}
	}
	slots.offered[project] += count
	d.offered[project] += count
	if slots.offered[project] == 0 {
		delete(slots.offered, project)
	}
	if d.offered[project] == 0 {
		delete(d.offered, project)
	}
}

// yieldingByProject counts, of executingByProject, the runs that go last; the units a call holds
// slots for are not told apart and count as other work until they are taken. The caller holds the
// mutex.
func (d *AgentDispatch) yieldingByProject() map[uuid.UUID]int {
	yielding := map[uuid.UUID]int{}
	for _, held := range d.running {
		if held.yields {
			yielding[held.project]++
		}
	}
	for id, written := range d.writing {
		if written.found != nil && written.found.Assignment != nil {
			id = written.found.Assignment.ID
		}
		if _, running := d.running[id]; !running && written.yields {
			yielding[written.project]++
		}
	}
	return yielding
}

// mayYield says whether agent may be given the run now, as far as the parts to come decide: every
// run but one that goes last. The caller holds the mutex.
func (d *AgentDispatch) mayYield(run *waitingRun, agent *dispatchedAgent, executing map[uuid.UUID]int) bool {
	return !run.yields || d.spareFor(agent, executing) > 0
}

// spareFor is how many places of agent work that goes last may take: none while the parts to come
// of running split runs, of the projects the agent takes, are as many as the free places of the
// agents that take work of one of those projects (B174). The places of all of them count, so a
// fleet keeps as many free as there are parts to come, not as many on each agent. The caller holds
// the mutex.
func (d *AgentDispatch) spareFor(agent *dispatchedAgent, executing map[uuid.UUID]int) int {
	owed, projects := d.queue.owed(executing, agent.takesProject)
	if owed == 0 {
		return math.MaxInt
	}
	free := 0
	for _, other := range d.agents {
		if d.takes(other) && slices.ContainsFunc(projects, other.takesProject) {
			free += other.freeSlots()
		}
	}
	return max(free-owed, 0)
}
