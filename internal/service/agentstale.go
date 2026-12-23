package service

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// stale takes an agent's `stale` of its running assignment (B83): the run's image moved on the
// agent, which ran nothing. The new digest and the raised fence are written in one guarded write,
// and `assign` follows on the agent's connection, or the run ends errored "the images kept moving"
// after model.MaximumReassignments; the write counts as an assignment in flight, so a welcome waits
// for it. A stale of another agent's or an earlier fence's assignment changes nothing: the record
// moved past it, and the agent learns so from the assign or the settled that followed.
func (d *AgentDispatch) stale(key uuid.UUID, generation int64, stale protocol.Stale) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	owner, owned := d.running[stale.Assignment]
	if d.ctx == nil || !owned || owner.agent != key || owner.fence != stale.Fence {
		return // not dispatching yet: the agent sends it again after its reconnect
	}
	run := stale.Assignment
	if unit, found := d.units[stale.Assignment]; found {
		// A unit's binary was built in the run's image, which its key names (B120, B121): it runs
		// in that image or not at all. A build assigned again too often ends as a command does
		// (B83), decided as any build given up.
		summary := ""
		switch {
		case unit.Kind == model.AssignmentKindUnit:
			summary = model.SummaryImageMovedSinceBuild
		case stale.Fence > model.MaximumReassignments:
			summary = model.SummaryImagesMoved
		}
		if summary != "" {
			go d.giveUp(d.ctx, runEnd{run: unit.ID, agent: key, fence: stale.Fence, summary: summary})
			return
		}
		run = unit.Run // a build ran nothing: the run moves to the new image with it
	}
	d.inflight[key]++
	go d.imageMoved(d.ctx, staleRun{agent: key, generation: generation, run: run}, stale)
}

// staleRun is the run a stale moves, and on which connection of its agent it came.
type staleRun struct {
	agent, run uuid.UUID
	generation int64
}

// imageMoved writes a stale's move, attempt after attempt with backoff while the agent's connection
// is current; then it sends the assign of the run's next fence.
func (d *AgentDispatch) imageMoved(ctx context.Context, of staleRun, stale protocol.Stale) {
	key, generation, run := of.agent, of.generation, of.run
	defer d.confirmDrained(key) // after the assign's turn to be sent
	we := wideevent.Begin(d.emitter, "run.image_moved")
	defer we.Emit()
	we.UUID("run.id", run).UUID("agent.key", key).Int64("run.fence", stale.Fence)
	moved, period, err := d.writeImageMoved(ctx, key, generation, run, stale)
	d.mutex.Lock()
	d.drain(key)
	if err != nil {
		d.mutex.Unlock()
		we.Failure(err)
		return
	}
	we.String("run.state", string(moved.State)).Int64("run.next_fence", moved.Fence()).String("run.digest", moved.ImageDigest)
	if moved.State.Ended() { // "the images kept moving": the feed's withdraw settles it
		d.mutex.Unlock()
		we.Success()
		return
	}
	if moved.IsUnits() {
		if !d.owns(period) {
			d.mutex.Unlock() // the resume takes and delivers it
			we.Success()
			return
		}
		d.buildMoved(*moved, key, stale, we)
		return
	}
	if owner, owned := d.running[moved.ID]; owned && owner.agent == key && owner.fence == stale.Fence {
		d.adopt(moved.ID, key, moved.Fence(), moved.ProjectID)
		d.armBackstop(*moved)
	}
	agent := d.agents[key]
	if agent == nil || !moved.TakenBy(agent.session) {
		d.mutex.Unlock() // the session's next welcome delivers it from the record
		we.Success()
		return
	}
	seq := d.sendAssign(agent, *moved)
	we.Int64("assign.seq", seq).Success()
}

// buildMoved takes a units run's build at its next fence and sends its assign, as imageMoved does
// a command's run; the caller holds the mutex, which buildMoved releases.
func (d *AgentDispatch) buildMoved(run model.Run, key uuid.UUID, stale protocol.Stale, we *wideevent.Event) {
	build := *run.Assignment
	if owner, owned := d.running[build.ID]; owned && owner.agent == key && owner.fence == stale.Fence {
		d.unitRuns[run.ID] = run
		d.takeUnit(build, d.unitRuns)
		d.rebindCopy(build.ID, key, stale.Fence, build.Fence)
	}
	agent := d.agents[key]
	if agent != nil {
		seq, sent, err := d.deliverUnit(agent, run, build)
		if sent {
			if err != nil {
				we.Failure(err)
				return
			}
			we.Int64("assign.seq", seq).Success()
			return
		}
	}
	d.mutex.Unlock() // the session's next welcome delivers it from the record
	we.Success()
}

// writeImageMoved is the stale's guarded write, tried again with backoff while the agent's
// connection is current; a stale the record moved past is model.ErrConflict. A write whose commit
// landed but whose answer was lost shows as a conflict on the next try: the record then holds the
// run at the next fence with the digest the stale read, which is answered as written, so its assign
// still goes (as assignedBefore does for an assignment). period is the leader's when the attempt
// that answered began: one that wrote after a resume is the dispatch's to send, the resume having
// read the record before it.
func (d *AgentDispatch) writeImageMoved(
	ctx context.Context, key uuid.UUID, generation int64, run uuid.UUID, stale protocol.Stale,
) (moved *model.Run, period uint64, err error) {
	for attempt := 1; ; attempt++ {
		if !d.hub.Current(key, generation) {
			return nil, 0, errAgentGone // the agent sends its stale again once a connection delivers
		}
		d.mutex.Lock()
		period = d.period
		d.mutex.Unlock()
		moved, err := d.writeImageMovedOnce(ctx, key, run, stale)
		if errors.Is(err, model.ErrConflict) && attempt > 1 {
			moved, err = d.movedBefore(ctx, key, run, stale)
		}
		if err == nil || errors.Is(err, model.ErrConflict) || errors.Is(err, model.ErrNotFound) || errors.Is(err, model.ErrInvalid) {
			return moved, period, err
		}
		timer := time.NewTimer(d.verdictBackoff(attempt))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, 0, ctx.Err()
		case <-timer.C:
		}
	}
}

// movedBefore answers the run if the record holds it on the agent at the fence after the stale's,
// with the digest the stale read: an earlier attempt's write committed. model.ErrConflict otherwise.
func (d *AgentDispatch) movedBefore(ctx context.Context, key, id uuid.UUID, stale protocol.Stale) (*model.Run, error) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	run, err := d.runs.ByID(reading, id)
	switch {
	case err != nil:
		return nil, err
	case run.State == model.RunStateRunning && run.Assignment != nil && run.Assignment.IsOf(key, stale.Fence+1) &&
		run.ImageDigest != "" && run.ImageDigest == stale.Digests[run.Image]:
		return run, nil
	}
	return nil, model.ErrConflict
}

// writeImageMovedOnce is one attempt of the stale's write, fenced and bounded.
func (d *AgentDispatch) writeImageMovedOnce(ctx context.Context, key, run uuid.UUID, stale protocol.Stale) (*model.Run, error) {
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	return d.moveImage(attempt, run, key, stale.Fence, stale.Digests)
}

// drain ends a write that counted as the agent's assignment in flight; the caller holds the mutex.
func (d *AgentDispatch) drain(key uuid.UUID) {
	if agent := d.agents[key]; agent != nil {
		agent.writes++
	}
	if d.inflight[key]--; d.inflight[key] <= 0 {
		delete(d.inflight, key)
	}
	close(d.drained)
	d.drained = make(chan struct{})
}

// rebindCopy hands the run's log copy from the fence whose image moved to the next one (B89): a
// build's refused assignment wrote nothing, and its successor's log starts at the same path. The
// caller holds the mutex.
func (d *AgentDispatch) rebindCopy(run, key uuid.UUID, refused, next int64) {
	if current := d.copies[run]; current != nil && current.agent == key && current.fence == refused && !current.ending {
		current.fence, current.end, current.asked = next, -1, -1
	}
}
