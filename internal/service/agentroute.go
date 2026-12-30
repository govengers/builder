package service

import (
	"bytes"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/govengers/builder/internal/model"
)

// imageWaitLimit is how often the loss of an agent that held a run's image starts its wait for one
// anew, so an agent that comes and goes cannot keep the run for ever.
const imageWaitLimit = 48

// departureCount is how often a whole run waited anew for an agent with its image (route, B83).
type departureCount struct {
	// departure is the last loss of an agent the run waited anew for, departures how many it did
	// (imageWaitLimit).
	departure  time.Time
	departures int
}

// until counts a loss at departed, one since offered and later than any counted, and answers when
// the wait that began at offered ends.
func (c *departureCount) until(offered, departed time.Time, wait time.Duration) time.Time {
	if departed.After(offered) && departed.After(c.departure) && c.departures < imageWaitLimit {
		c.departure = departed
		c.departures++
	}
	since := offered
	if c.departure.After(since) {
		since = c.departure
	}
	return since.Add(wait)
}

// route answers the agent an assignment of run goes to now (design B83): of the agents with a
// free slot, those that hold the run's image by routes, the one that last executed the run's
// affinity key unless it is much busier than another (B155), else the one with the most free
// slots, equal ones by key. A part that others need, and the agents it runs on, count differently
// (agentplacement.go). It answers none while the agents that hold the image are busy. While no connected
// agent holds it, the run waits imageWait for one, counted from the later of its offer and the
// last loss of an agent that held the image or was to, of which it counts imageWaitLimit on the
// run. until is when that wait ends; after it any free agent takes the run and ends it errored
// "the image is missing". While the image is coming (B145) the run waits until pullWait after it
// was queued, whenever it was offered, and no shorter than it would without the pull. An agent
// without room pulls nothing (B172): that it has room again starts both waits anew, counted as a
// loss is. Only agents that take the run's project are asked (B158), and of a run that follows
// others those that can take its files (B168); while no connected one does, or those that do have no
// room, the run stays queued. The caller holds the mutex.
func (d *AgentDispatch) route(run *waitingRun, routes imageRoutes) (agent *dispatchedAgent, until time.Time) {
	image := projectImage{project: run.project, reference: run.image}
	placing := choice{needed: run.prepares}
	if !run.prepares {
		placing.apart = d.placesApart()
	}
	holder, other := placing, placing
	last := d.warm.last(run.affinity)
	reported := false
	for _, candidate := range d.agents {
		if !candidate.takesProject(run.projectName) || !candidate.canTake(run) || run.left(candidate.key) {
			continue // B158, B168: it neither takes the run nor counts as a holder of its image
		}
		holds := routes.holds[candidate.key][image]
		reported = reported || holds
		if !d.takesRun(candidate, run) {
			continue
		}
		other.consider(candidate, last)
		if holds {
			holder.consider(candidate, last)
		}
	}
	if reported {
		return holder.agent(), time.Time{}
	}
	roomSince := d.roomSince(run)
	departed := latest(routes.departed[image], routes.ceased[run.image], roomSince)
	end := run.until(run.offered, departed, d.imageWait)
	if d.pullWait > 0 && routes.coming[run.image] {
		from := run.queuedAt
		if roomSince.After(from) && (run.departures < imageWaitLimit || !run.departure.Before(roomSince)) {
			from = roomSince // also before the offer, which counts as no loss
		}
		if pulled := from.Add(d.pullWait); pulled.After(end) {
			end = pulled // never shorter than without the pull
		}
	}
	if routes.now.Before(end) {
		return nil, end
	}
	return other.agent(), time.Time{}
}

// takesRun says whether the agent takes work now, this run's: one that goes last only while
// nothing is on its way of a project the agent takes (B174). It only chooses between agents: a run
// no agent takes for this is not unserved or stranded.
func (d *AgentDispatch) takesRun(agent *dispatchedAgent, run *waitingRun) bool {
	if d.idle != nil && d.idle.left[agent.key] {
		return false
	}
	return d.takes(agent) && (!run.yields || d.mayTakeLast(agent))
}

// latest is the last of the times.
func latest(times ...time.Time) time.Time { return slices.MaxFunc(times, time.Time.Compare) }

// roomSince is when an agent that can be given the run last had room again, zero for never; the
// caller holds the mutex.
func (d *AgentDispatch) roomSince(run *waitingRun) time.Time {
	var last time.Time
	for _, agent := range d.agents {
		if agent.takesProject(run.projectName) && agent.canTake(run) && agent.roomSince.After(last) {
			last = agent.roomSince
		}
	}
	return last
}

// mayTake says whether the agent may take a unit of run: it takes new work of the run's project
// and holds its image (AgentHub.mayTakeAny). The caller holds the mutex.
func (d *AgentDispatch) mayTake(key uuid.UUID, run model.Run) bool {
	if agent, connected := d.agents[key]; connected && !agent.worksOn(run.Project) {
		return false
	}
	// without a hub: a dispatch of a test, which has no reports
	return d.hub == nil || d.hub.mayTakeAny(run, key)
}

// worksOn says whether the agent takes new work of the project: one it names (B158), while it
// does not drain (B147) and has room on its disk (B172).
func (a *dispatchedAgent) worksOn(project string) bool {
	return a.willWorkOn(project) && !a.lacksRoom()
}

// lacksRoom says whether the agent takes nothing for now: its disk has no room (B172), or it holds
// every slot back after sandboxes it could not prepare.
func (a *dispatchedAgent) lacksRoom() bool { return a.noRoom || a.unprepared != "" && a.free == 0 }

// willWorkOn is worksOn apart from the room, which comes back.
func (a *dispatchedAgent) willWorkOn(project string) bool {
	return !a.draining && a.takesProject(project)
}

// workersOn are the connected agents that take new work of the project; the caller holds the mutex.
func (d *AgentDispatch) workersOn(project string) []uuid.UUID {
	keys := []uuid.UUID{}
	for key, agent := range d.agents {
		if agent.worksOn(project) {
			keys = append(keys, key)
		}
	}
	return keys
}

// roomlessOf are the connected agents that take new work of the project once they have room; the
// caller holds the mutex.
func (d *AgentDispatch) roomlessOf(project string) []uuid.UUID {
	keys := []uuid.UUID{}
	for key, agent := range d.agents {
		if agent.lacksRoom() && agent.willWorkOn(project) {
			keys = append(keys, key)
		}
	}
	return keys
}

// takeableRuns are the units runs the agent may take a unit of: only theirs are asked for and
// shared a slot (B143). The caller holds the mutex.
func (d *AgentDispatch) takeableRuns(key uuid.UUID) map[uuid.UUID]bool {
	runs := map[uuid.UUID]bool{}
	for id, run := range d.unitRuns {
		if d.mayTake(key, run) {
			runs[id] = true
		}
	}
	return runs
}

// fitUnit says whether agent takes a unit of run as the source read it: nil or ErrAgentUnfit.
func (d *AgentDispatch) fitUnit(agent *dispatchedAgent, run model.Run) error {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.mayTake(agent.key, run) {
		return nil
	}
	return ErrAgentUnfit
}

// imageRoutes is the walk's snapshot of the pool, whose mutex is a leaf under the dispatch's.
func (d *AgentDispatch) imageRoutes() imageRoutes {
	return d.hub.pool.routes()
}

// takes says whether the agent takes an assignment: it has a free slot and no forgotten session
// waits for its reconciliation (B85). The caller holds the mutex.
func (d *AgentDispatch) takes(agent *dispatchedAgent) bool {
	_, forgetting := d.forgetting[agent.key]
	return !forgetting && agent.freeSlots() > 0
}

// anyTakes says whether some agent takes an assignment; the caller holds the mutex.
func (d *AgentDispatch) anyTakes() bool {
	for _, agent := range d.agents {
		if d.takes(agent) {
			return true
		}
	}
	return false
}

// freer answers the agent of the two, both restricted or both open, with more free slots, each
// less the places apart counts it busier; of equal ones by key, so the choice is stable. best may
// be nil.
func freer(best, agent *dispatchedAgent, apart map[uuid.UUID]int) *dispatchedAgent {
	if best == nil {
		return agent
	}
	free, bestFree := agent.freeSlots()-apart[agent.key], best.freeSlots()-apart[best.key]
	if free < bestFree || free == bestFree && bytes.Compare(agent.key[:], best.key[:]) > 0 {
		return best
	}
	return agent
}

// armImageWait assigns again at end, when a run stops waiting for an agent with its image. One
// timer serves the dispatch, armed at the earliest such moment; the zero end arms none. The caller
// holds the mutex.
func (d *AgentDispatch) armImageWait(end time.Time) {
	if d.stopped || end.IsZero() || (d.imageTimer != nil && !end.Before(d.imageTimerEnd)) {
		return
	}
	d.disarmImageWait()
	armed := &deadline{}
	armed.stop = d.afterFunc(time.Until(end), func() {
		d.mutex.Lock()
		current := d.imageTimer == armed
		if current {
			d.imageTimer = nil
		}
		d.mutex.Unlock()
		if current {
			d.assign()
		}
	})
	d.imageTimer, d.imageTimerEnd = armed, end
}

// disarmImageWait stops the image wait's timer; the caller holds the mutex.
func (d *AgentDispatch) disarmImageWait() {
	if d.imageTimer != nil {
		d.imageTimer.stop()
		d.imageTimer = nil
	}
}

// PoolChanged implements AgentObserver: a report may name an image a run waits for, or take one
// away, after which a units run's wait is to be armed.
func (d *AgentDispatch) PoolChanged() { d.assign() }
