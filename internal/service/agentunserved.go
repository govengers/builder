package service

import (
	"context"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// Waiting for an agent is a matter of the units run, not of an offer (B143). A units run without
// a held build or unit and without an eligible agent (mayTakeAny) gets one wait of imageWait, its
// first deadline, which no agent that comes or goes changes; only a build or unit of the run the
// dispatch takes, the run's end, a resume (the new period arms anew) and the server's stop remove
// it. A first deadline with no agent eligible ends nothing: a last wait replaces it. A pull only
// lengthens: a last deadline that finds no agent eligible but one still pulling the run's image
// ends nothing, until pullWait after the run was queued, as a whole run waits for a pull (B145).
// While an agent only lacks room for the run (awaitsRoom, B172) no deadline runs: it is the one
// thing that takes a wait back which already runs. At the last deadline the source ends the run if,
// in the transaction that would end it, the wait and its period still stand and no agent is
// eligible. Every other look removes the wait and looks at the run anew.

// unservedWait is one wait of a units run: its timer, and whether it follows a deadline at which
// no agent was eligible. Another wait is another value.
type unservedWait struct {
	last bool
	stop func() bool
}

// disarmRoomless takes back the wait of every units run that only waits for an agent's room; the
// caller holds the mutex.
func (d *AgentDispatch) disarmRoomless() {
	for id := range d.unserved {
		if run, known := d.unitRuns[id]; known && d.awaitsRoom(run) {
			d.disarmUnserved(id)
		}
	}
}

// watchUnserved arms the wait of every units run that lacks one and needs it, and takes back that of
// a run that waits for room; the caller holds the mutex.
func (d *AgentDispatch) watchUnserved() {
	if d.source == nil || len(d.unitRuns) == 0 {
		return
	}
	d.disarmRoomless()
	held := map[uuid.UUID]bool{}
	for _, assignment := range d.units {
		held[assignment.Run] = true
	}
	for id, run := range d.unitRuns {
		if d.unserved[id] == nil && !held[id] && !d.served(run) { // a held one: its agent's grace and backstops see to it
			d.armUnserved(id, false, d.imageWait)
		}
	}
}

// served says whether some connected agent may take a unit of run, now or once it has room. The
// caller holds the mutex.
func (d *AgentDispatch) served(run model.Run) bool {
	if d.awaitsRoom(run) {
		return true
	}
	workers := d.workersOn(run.Project)
	if d.hub == nil {
		return len(workers) > 0
	}
	return d.hub.mayTakeAny(run, workers...)
}

// awaitsRoom says whether a connected agent takes the run's project and runs under its policy but
// has no room (B172). Its images are not asked for: an agent without room pulls none, and what
// cleans up its host's images may have taken the run's. The caller holds the mutex.
func (d *AgentDispatch) awaitsRoom(run model.Run) bool {
	roomless := d.roomlessOf(run.Project)
	if d.hub == nil {
		return len(roomless) > 0
	}
	return d.hub.runsUnderAny(run, roomless...)
}

// pullLeft is how much longer the run's wait may stretch for an agent that pulls its image: none
// without one, or past pullWait after the run was queued, or after such an agent had room again,
// before which it pulled nothing. The caller holds the mutex.
func (d *AgentDispatch) pullLeft(run model.Run) time.Duration {
	if d.pullWait <= 0 || d.hub == nil || run.QueuedAt == nil {
		return 0
	}
	var left time.Duration
	for _, key := range d.hub.pullImage(run, d.workersOn(run.Project)...) {
		from := *run.QueuedAt
		if since := d.agents[key].roomSince; since.After(from) {
			from = since
		}
		left = max(left, time.Until(from.Add(d.pullWait)))
	}
	return left
}

// armUnserved arms a wait of the run for so long, its last one or not; the caller holds the mutex.
func (d *AgentDispatch) armUnserved(run uuid.UUID, last bool, after time.Duration) {
	if d.stopped {
		return
	}
	if d.unserved == nil {
		d.unserved = map[uuid.UUID]*unservedWait{}
	}
	wait, period := &unservedWait{last: last}, d.period
	d.unserved[run] = wait
	wait.stop = d.afterFunc(after, func() { d.expireUnserved(run, wait, period) })
}

// disarmUnserved forgets the run's wait; the caller holds the mutex.
func (d *AgentDispatch) disarmUnserved(run uuid.UUID) {
	if wait, found := d.unserved[run]; found {
		wait.stop()
		delete(d.unserved, run)
	}
}

// expireUnserved takes a wait's deadline: the first one with no agent eligible arms the last,
// the last one asks the source to end the run. Whatever else, the spent wait goes and the run is
// looked at anew.
func (d *AgentDispatch) expireUnserved(run uuid.UUID, wait *unservedWait, period uint64) {
	d.mutex.Lock()
	if d.unserved[run] != wait {
		d.mutex.Unlock()
		return
	}
	if !d.owns(period) { // paused: neither deadline goes further, the resume arms anew (B81)
		delete(d.unserved, run)
		d.mutex.Unlock()
		return
	}
	if read := d.unitRuns[run]; !d.served(read) {
		// Two whole waits come first, whatever is pulled: a pull only lengthens, up to its
		// deadline.
		after := d.imageWait
		if wait.last {
			after = min(after, d.pullLeft(read))
		}
		if !wait.last || after > 0 {
			d.armUnserved(run, true, after)
			d.mutex.Unlock()
			return
		}
	}
	ctx := d.leadingContext()
	d.mutex.Unlock()
	if wait.last {
		d.writeUnserved(ctx, run, wait, period)
	}
	d.mutex.Lock()
	if d.unserved[run] == wait {
		delete(d.unserved, run)
	}
	d.mutex.Unlock()
	d.assign()
}

// writeUnserved writes that end; the caller holds no mutex.
func (d *AgentDispatch) writeUnserved(ctx context.Context, id uuid.UUID, wait *unservedWait, period uint64) {
	we := wideevent.Begin(d.emitter, "units.unserved")
	defer we.Emit()
	we.UUID("run.id", id)
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, max(d.attemptTimeout, time.Second))
	defer cancel()
	refused := false
	err := d.source.Unserved(attempt, id, func(run model.Run) (string, bool) {
		summary, unserved := d.stillUnserved(run, wait, period)
		refused = !unserved
		return summary, unserved
	})
	if err != nil {
		we.Failure(err)
		return
	}
	we.Bool("units.unserved_refused", refused).Success()
}

// stillUnserved says whether the wait of period still stands and no agent is eligible for the run
// as the end's transaction read it, nor pulls its image; and then why, for the run's summary.
func (d *AgentDispatch) stillUnserved(run model.Run, wait *unservedWait, period uint64) (string, bool) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !d.owns(period) || d.unserved[run.ID] != wait || d.served(run) || d.pullLeft(run) > 0 {
		return "", false
	}
	return d.whyUnserved(run.Project), true
}

// whyUnserved is why no agent is eligible for a run of the project; the caller holds the mutex.
func (d *AgentDispatch) whyUnserved(project string) string {
	if len(d.workersOn(project)) > 0 || len(d.roomlessOf(project)) > 0 {
		return model.SummaryNoAgent
	}
	for _, agent := range d.agents {
		if agent.takesProject(project) { // one that takes new work would be among those above
			return model.SummaryAgentsDraining(project)
		}
	}
	return model.SummaryNoAgentTakes(project)
}
