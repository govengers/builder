package service

import (
	"context"
	"fmt"
	"maps"
	"runtime/debug"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// Work that goes last (B174) is given out only while no other work is on its way: no run of a
// project the agent takes that does not go last is queued, runs split or with units, or waits for
// its source. A run that goes last is no units run (refused at the request). Nothing is counted and no place is kept free. Other work never waits for this look:
// its walks give out none of the last work, and the look, once a second while some waits, reads
// the record outside the mutex and then walks with what it read, once.
const (
	// blocksWhileBusy bounds how long a queued or split run holds the last work back: a queued run
	// has no deadline, and one no agent can take stays queued for ever (B158).
	blocksWhileBusy = time.Hour
	// blocksWhileUnits bounds the same of a running units run: its units are offered all along, and
	// a run that goes last would take the slots between two of its offers.
	blocksWhileUnits = 24 * time.Hour
	// blocksWhileWaiting bounds the same of a run that still waits for its source.
	blocksWhileWaiting = 10 * time.Minute
	// idleFresh is how old the look at the record may be, counted from before the read, when work
	// that goes last is given out on it.
	idleFresh = 2 * time.Second
	// idlePass is how often the record is looked at while work that goes last waits.
	idlePass = time.Second
)

// idle is one look at the record: the projects with work on its way, since when it is read, and
// the leading period it was read in.
type idle struct {
	blocking []string
	since    time.Time
	period   uint64
	// left are the agents the walk leaves to the ordinary dispatch, and waits the projects of which
	// it gives out no run that goes last (leaveToOrdinary).
	left, waits map[uuid.UUID]bool
	// asked are the ordinary runs the walk has left already, questions how often it asked for
	// their agents: what it does under the mutex for them is bounded by these.
	asked     map[uuid.UUID]bool
	questions int
}

// fresh says whether a walk may still begin on the look. A walk asks once, when it begins: what it
// decides while it runs does not turn with the clock.
func (i *idle) fresh() bool { return i != nil && time.Since(i.since) < idleFresh }

// lets says whether the look finds no work on its way of a project takes accepts.
func (i *idle) lets(takes func(project string) bool) bool {
	return i != nil && !slices.ContainsFunc(i.blocking, takes)
}

// lookAt reads what is on its way, bounded so that the answer is still fresh.
func lookAt(ctx context.Context, read func(context.Context) ([]string, error)) (*idle, error) {
	since := time.Now()
	bounded, cancel := context.WithTimeout(ctx, idleFresh)
	defer cancel()
	blocking, err := read(bounded)
	if err != nil {
		return nil, err
	}
	return &idle{blocking: blocking, since: since}, nil
}

// reportLook reports a look that failed or panicked: the last work waits for the next. It is
// deferred itself, so that it recovers the panic (CON-001).
func reportLook(emitter wideevent.Emitter, failed *error) {
	err := *failed
	if recovered := recover(); recovered != nil {
		err = fmt.Errorf("panic: %v\n%s", recovered, debug.Stack())
	}
	if err != nil {
		we := wideevent.Begin(emitter, "run.idle_look")
		we.Failure(err)
		we.Emit()
	}
}

// watchIdle looks for work that goes last once a second until ctx ends.
func watchIdle(ctx context.Context, look func(context.Context)) {
	ticker := time.NewTicker(idlePass)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			look(ctx)
		}
	}
}

// lastWaits says whether a queued run that goes last waits; the caller holds the mutex.
func (d *AgentDispatch) lastWaits() bool {
	return slices.ContainsFunc(d.queue.waiting, func(run waitingRun) bool { return run.yields })
}

// lookLast reads the record while work that goes last waits and walks the queue with what it read,
// which gives that work out, and no other, where nothing is on its way. A read that turned old or
// is of a leading period before walks nothing.
func (d *AgentDispatch) lookLast(ctx context.Context) {
	var err error
	defer reportLook(d.emitter, &err)
	d.mutex.Lock()
	wanted, period := d.serving() && !d.holding && d.lastWaits(), d.period
	if wanted {
		ctx = d.leadingContext()
	}
	d.mutex.Unlock()
	if !wanted {
		return
	}
	found, err := lookAt(ctx, d.blockingProjects)
	if err != nil {
		return
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !found.fresh() || !d.owns(period) {
		return
	}
	d.idle = found
	defer func() { d.idle = nil }()
	d.assignWaiting()
}

// keptFromLook says whether the walk of a look does not give the run out: every ordinary one, for
// which it leaves what that needs, and one that goes last of a project such a run waits of. The
// turns ask all ordinary runs before any that goes last. The caller holds the mutex.
func (d *AgentDispatch) keptFromLook(run *waitingRun, routes imageRoutes) bool {
	if !run.yields {
		// Once: the turns ask again for every run the walk gives out, and nothing that was left
		// comes back.
		if !d.idle.asked[run.run] {
			if d.idle.asked == nil {
				d.idle.asked = map[uuid.UUID]bool{}
			}
			d.idle.asked[run.run] = true
			d.leaveToOrdinary(run, routes)
		}
		return true
	}
	return d.idle.waits[run.project]
}

// leaveToOrdinary takes out of the walk of a look what the ordinary run needs to start now: every
// agent that could take it, and, when there is one, its project's place under maximumRunning, of
// which the walk then gives out no run that goes last. That walk gives out no ordinary run: a free
// slot may be one assign() is about to offer the units first (B123). Until its project is left,
// which agents could take the run is asked without the ones other runs left out: it may be one of
// those it starts on. The caller holds the mutex.
func (d *AgentDispatch) leaveToOrdinary(run *waitingRun, routes imageRoutes) {
	if d.idle.waits[run.project] {
		d.leaveAgents(run, routes)
		return
	}
	before := d.idle.left
	d.idle.left = map[uuid.UUID]bool{}
	if d.leaveAgents(run, routes) {
		if d.idle.waits == nil {
			d.idle.waits = map[uuid.UUID]bool{}
		}
		d.idle.waits[run.project] = true
	}
	maps.Copy(d.idle.left, before)
}

// leaveAgents leaves out every agent the walk would still give the run to, one by one, and says
// whether there was one. The caller holds the mutex.
func (d *AgentDispatch) leaveAgents(run *waitingRun, routes imageRoutes) (found bool) {
	for {
		d.idle.questions++
		agent, _ := d.route(run, routes)
		if agent == nil {
			return found
		}
		if d.idle.left == nil {
			d.idle.left = map[uuid.UUID]bool{}
		}
		d.idle.left[agent.key], found = true, true
	}
}

// mayTakeLast says whether the agent may be given work that goes last: only in a walk of a look
// that finds nothing on its way of a project it takes. The caller holds the mutex.
func (d *AgentDispatch) mayTakeLast(agent *dispatchedAgent) bool {
	return d.idle.lets(agent.takesProject)
}

// yieldingByProject counts, of executingByProject, the runs that go last; the caller holds the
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
