package service

import (
	"context"
	"errors"
	"maps"
	"slices"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// The offer of units to an agent's free slots (B123): one call of the source per agent at a time,
// each slot it was offered reserved until the assignment that takes it is counted, or the source
// left it.

// unitOffer is a call of the source that runs for an agent; again: the agent was offered units
// while it ran, so it is asked once more. Every event that may give it some offers it, and the call
// may have read before that event.
type unitOffer struct{ again bool }

// offerUnits offers every agent's free slots; the caller holds the mutex.
func (d *AgentDispatch) offerUnits() {
	for _, agent := range d.agents {
		d.offerTo(agent)
	}
}

// offerTo asks the source for the next units of an agent with free slots while a units run runs
// that it may take one of; the caller holds the mutex. Their slots are held while the call runs, so the queued runs take
// only what it leaves.
func (d *AgentDispatch) offerTo(agent *dispatchedAgent) {
	// held: no slot is allocated, the units' neither (B139).
	if d.source == nil || d.holding || len(d.unitRuns) == 0 {
		return
	}
	if offer := d.offering[agent.key]; offer != nil {
		offer.again = true // though its slots are all held by the call
		return
	}
	if !d.takes(agent) { // any agent that takes work: no route by image
		return
	}
	projects, runs := d.takeableProjects(agent.key)
	if len(projects) == 0 {
		return
	}
	free := agent.freeSlots()
	d.offering[agent.key] = &unitOffer{}
	agent.pending += free
	d.inflight[agent.key]++
	go d.nextUnits(d.ctx, agent, unitSlots{free: free, projects: projects, runs: runs, period: d.period})
}

// unitSlots are what one call of the source is made for: the agent's free slots, the projects
// and runs whose units it may take, and the leading period that reserved them.
type unitSlots struct {
	free     int
	projects map[uuid.UUID]bool
	runs     map[uuid.UUID]bool
	period   uint64
}

// nextUnits takes the source's next units of the agent: each assignment is created in the source's
// transaction, then, once it committed, made the agent's, its backstop armed and its assign sent on
// the agent's connection if it is still the current one (else its welcome delivers it). The slots
// the source left go to the queued runs; the source is asked again only if something happened for
// it meanwhile, never because it left slots.
func (d *AgentDispatch) nextUnits(ctx context.Context, agent *dispatchedAgent, slots unitSlots) {
	free, period := slots.free, slots.period
	we := wideevent.Begin(d.emitter, "units.assign")
	defer we.Emit()
	we.UUID("agent.key", agent.key).Int("agent.free", free)
	defer d.confirmDrained(agent.key) // after the assigns' turns to be sent
	defer d.beginRead()()             // an end meanwhile is marked: the registration does not take it back
	taken := 0
	take := func(batch []model.Assignment) {
		taken += len(batch)
		d.takeBatch(ctx, agent, batch, slots.period)
	}
	writing, release := d.hub.fence(ctx)
	failed, err := d.handOut(writing, agent, slots, take)
	release()
	if err != nil {
		we.Failure(err)
		take(d.committed(ctx, failed))
	}
	we.Int("units.assigned", taken)
	if err == nil {
		we.Success()
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if !d.owns(period) {
		d.offering[agent.key].again = true // nothing of it was taken: asked again by the period that serves
	}
	agent.pending -= free - taken
	d.drain(agent.key)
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

// takeBatch makes the units one call of the source committed the agent's and sends them, before
// the next call: whatever ends or requeues one meanwhile finds it registered. While paused they
// are only taken: the pause's end delivers them. Once another leading period began than period,
// before the first or while one was sent, the rest is read again and only those the record still
// shows held are taken: what ended in the pause told the dispatch nothing (as lockStanding does
// for a run's write). The caller holds no mutex.
func (d *AgentDispatch) takeBatch(ctx context.Context, agent *dispatchedAgent, batch []model.Assignment, period uint64) {
	d.mutex.Lock()
	for len(batch) > 0 {
		if period != d.period {
			period = d.period
			count := len(batch)
			d.mutex.Unlock()
			batch = d.committed(ctx, batch)
			d.mutex.Lock()
			agent.pending -= count - len(batch)
			continue
		}
		assignment := batch[0]
		batch = batch[1:]
		agent.pending--                    // counted by its assign below, under this same hold of the mutex
		d.takeUnit(assignment, d.unitRuns) // a run that ended meanwhile gives its unit up
		_, sent, err := d.sendHeld(agent, assignment.ID)
		if err != nil {
			wideevent.FromContext(ctx).Err("units.assign_error", err)
		}
		if sent {
			d.mutex.Lock()
		}
	}
	d.mutex.Unlock()
}

// owned says whether what began in period still writes: asked once its fence is taken (B81).
func (d *AgentDispatch) owned(period uint64) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.owns(period)
}

// handOut asks the source for units while slots are free and a project the agent may take has some
// waiting, the longest waiting first; a project that leaves its share unused has no more for it. take gets what each call committed; a call
// that failed answers what it had created.
func (d *AgentDispatch) handOut(
	ctx context.Context, agent *dispatchedAgent, slots unitSlots, take func([]model.Assignment),
) ([]model.Assignment, error) {
	if !d.owned(slots.period) {
		return nil, nil
	}
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	waiting, err := d.source.Waiting(reading, slices.Collect(maps.Keys(slots.projects)))
	if err != nil {
		return nil, err
	}
	slices.SortStableFunc(waiting, func(left, right model.WaitingUnits) int { return left.Since.Compare(right.Since) })
	for free := slots.free; d.owned(slots.period); {
		quota, left := map[uuid.UUID]int{}, free
		for _, units := range waiting {
			if share := min(left, units.Units); share > 0 {
				quota[units.Project], left = share, left-share
			}
		}
		if len(quota) == 0 {
			break
		}
		var created []model.Assignment
		handed, err := d.next(ctx, agent, slots.runs, quota, &created)
		if err != nil {
			return created, err
		}
		take(created)
		for _, count := range handed {
			free -= count
		}
		for index := range waiting {
			waiting[index].Units -= handed[waiting[index].Project]
		}
		waiting = slices.DeleteFunc(waiting, func(units model.WaitingUnits) bool { return handed[units.Project] < quota[units.Project] })
	}
	return nil, nil
}

// next is one call of the source within quota; it appends the assignments it created to created and
// answers how many each project got.
func (d *AgentDispatch) next(
	ctx context.Context, agent *dispatchedAgent, runs map[uuid.UUID]bool, quota map[uuid.UUID]int, created *[]model.Assignment,
) (map[uuid.UUID]int, error) {
	handed := map[uuid.UUID]int{}
	bounded, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	err := d.source.Next(bounded, agent.key, runs, quota, func(ctx context.Context, next NewAssignment) (model.Assignment, error) {
		assignment, err := d.createUnit(ctx, agent, next)
		if err == nil {
			*created = append(*created, assignment)
			handed[next.Of.ProjectID]++
		}
		return assignment, err
	})
	return handed, err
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
