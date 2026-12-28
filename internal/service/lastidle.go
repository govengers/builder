package service

import (
	"context"
	"fmt"
	"runtime/debug"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
)

// Work that goes last (B174) is given out only while no other work is on its way: no run of a
// project the agent takes that does not go last is queued, runs split or with units, or waits for
// its source. Nothing is counted and no place is kept free. Other work never waits for this look:
// its walks give out none of the last work, and the look, once a second while some waits, reads
// the record outside the mutex and then walks with what it read, once.
const (
	// blocksWhileBusy bounds how long a queued, split or units run holds the last work back: a
	// queued run has no deadline, and one no agent can take stays queued for ever (B158).
	blocksWhileBusy = time.Hour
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

// lastWaits says whether a queued run that goes last or a units run that does waits; the caller
// holds the mutex.
func (d *AgentDispatch) lastWaits() bool {
	for _, run := range d.unitRuns {
		if run.Last {
			return true
		}
	}
	return slices.ContainsFunc(d.queue.waiting, func(run waitingRun) bool { return run.yields })
}

// lookLast reads the record while work that goes last waits and gives it out on what it read. The
// agents are offered the units first, as at every assign: a queued run that goes last takes only
// the slots no offer holds, and a call that holds them keeps the look for its end.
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
	found.period = period
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.walkOn(found, func() {
		d.offerUnits()
		d.assignWaiting()
	})
}

// walkOn runs walk with the look, which may give out work that goes last where the look is fresh
// and of the leading period that serves; else without one. The caller holds the mutex.
func (d *AgentDispatch) walkOn(look *idle, walk func()) {
	if look.fresh() && d.owns(look.period) {
		d.idle = look
		defer func() { d.idle = nil }()
	}
	walk()
}

// mayTakeLast says whether the agent may be given work that goes last: only in a walk of a look
// that finds nothing on its way of a project it takes. The caller holds the mutex.
func (d *AgentDispatch) mayTakeLast(agent *dispatchedAgent) bool {
	return d.idle.lets(agent.takesProject)
}

// yieldingByProject counts, of executingByProject, the runs that go last, the units a call holds
// slots for included; the caller holds the mutex.
func (d *AgentDispatch) yieldingByProject() map[uuid.UUID]int {
	yielding := map[uuid.UUID]int{}
	for _, held := range d.running {
		if held.yields {
			yielding[held.project]++
		}
	}
	for project, count := range d.offeredLast {
		yielding[project] += count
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

// lastOf splits the units runs an agent may take into the others and those that go last; the
// caller holds the mutex.
func (d *AgentDispatch) lastOf(runs map[uuid.UUID]bool) (others, last map[uuid.UUID]bool) {
	others, last = map[uuid.UUID]bool{}, map[uuid.UUID]bool{}
	for id := range runs {
		if d.unitRuns[id].Last {
			last[id] = true
		} else {
			others[id] = true
		}
	}
	return others, last
}
