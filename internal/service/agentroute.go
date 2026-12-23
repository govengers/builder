package service

import (
	"bytes"
	"time"
)

// imageWaitLimit bounds, in waits from a run's offer (an hour at the default grace), how long ends
// of connections that had reported its image prolong its wait for one.
const imageWaitLimit = 48

// route answers the agent an assignment of run goes to now (design B83): of the agents with a
// free slot, those that hold the run's image by routes, the one with the most free slots, equal
// ones by key. It answers none while the agents that hold the image are busy. While no connected
// agent holds it, the run waits imageWait for one, counted from the later of its offer and the
// last end of a connection that had reported the image, but never past imageWaitLimit waits from
// its offer, so an agent that holds the image and comes and goes cannot keep it for ever. until is
// when that wait ends; after it any free agent takes the run and ends it errored "the image is missing". The caller holds the
// mutex.
func (d *AgentDispatch) route(run waitingRun, routes imageRoutes) (agent *dispatchedAgent, until time.Time) {
	image := projectImage{project: run.project, reference: run.image}
	var holder, other *dispatchedAgent
	reported := false
	for _, candidate := range d.agents {
		holds := routes.holds[candidate.key][image]
		reported = reported || holds
		if !d.takes(candidate) {
			continue
		}
		other = freer(other, candidate)
		if holds {
			holder = freer(holder, candidate)
		}
	}
	if reported {
		return holder, time.Time{}
	}
	since := run.offered
	if departed := routes.departed[image]; departed.After(since) {
		since = departed
	}
	end := since.Add(d.imageWait)
	if limit := run.offered.Add(imageWaitLimit * d.imageWait); end.After(limit) {
		end = limit
	}
	if routes.now.Before(end) {
		return nil, end
	}
	return other, time.Time{}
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

// freer answers the agent of the two with more free slots, equal ones by key, so the choice is
// stable; best may be nil.
func freer(best, agent *dispatchedAgent) *dispatchedAgent {
	if best == nil {
		return agent
	}
	more := agent.freeSlots() - best.freeSlots()
	if more > 0 || (more == 0 && bytes.Compare(agent.key[:], best.key[:]) < 0) {
		return agent
	}
	return best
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

// PoolChanged implements AgentObserver: a report may name an image a run waits for, and new
// targets may take a hold away, after which the run's wait is to be armed.
func (d *AgentDispatch) PoolChanged() { d.assign() }
