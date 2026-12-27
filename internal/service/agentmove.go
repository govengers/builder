package service

import (
	"context"
	"slices"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// A command run whose sandbox its agent could not prepare goes to another agent, once
// (model.Run.MoveOff): its command never started. The record moves it back to the queue in one
// write, guarded as a verdict is, and the router gives it anew.

// summaryUnpreparedVerdict ends a report that names a sandbox it could not prepare and a verdict
// a run can only have from its command: nothing green or red comes of it.
const summaryUnpreparedVerdict = "the agent reported a verdict for a sandbox it could not prepare"

// unpreparedErrored is finished with its outcome errored when it says that the sandbox could not
// be prepared, whatever else it says: no command ran then.
func unpreparedErrored(finished protocol.Finished) protocol.Finished {
	if finished.Unprepared != nil && finished.Outcome.Verdict != string(model.VerdictErrored) {
		finished.Outcome = protocol.Outcome{Verdict: string(model.VerdictErrored), Summary: summaryUnpreparedVerdict}
	}
	return finished
}

// neverStarted says whether finished proves that its command never started: it names the step the
// preparation failed at, no byte of a log, and no stage of a claimed sandbox or a command.
func neverStarted(finished protocol.Finished) bool {
	stages, err := model.ParseAgentStages(finished.Stages)
	if finished.Unprepared == nil || finished.LogBytes != 0 || err != nil {
		return false
	}
	return !slices.ContainsFunc([]model.Stage{model.StageClaim, model.StageHandoff, model.StageCommand}, func(stage model.Stage) bool {
		_, reached := stages[stage]
		return reached
	})
}

// left says whether the run left the agent: it goes there never again.
func (w *waitingRun) left(agent uuid.UUID) bool { return w.moved != nil && w.moved.Agent == agent }

// movesOff says whether the run of the agent's finished goes to another agent: a command run that
// did not move before, whose command never started, while another agent may take it now. A run
// whose log holds a byte of this agent's stays: nobody reads it as the next one's.
func (d *AgentDispatch) movesOff(key uuid.UUID, finished protocol.Finished) bool {
	if !neverStarted(finished) {
		return false
	}
	d.mutex.Lock()
	defer d.mutex.Unlock()
	run, held := d.commands[finished.Assignment]
	return held && run.MayMove(key, finished.Fence) && d.anotherMayTake(key, run) &&
		d.logSizeLocked(run.ID, d.generationOf(run.ID, finished.Fence)) == 0
}

// anotherMayTake says whether a connected agent other than key may be given the run: it takes new
// work of the project, neither lacks room nor holds its slots back, can take the run, and holds its
// image where any agent says it does. One that is only busy may: the run waits for it. The caller
// holds the mutex.
func (d *AgentDispatch) anotherMayTake(key uuid.UUID, run model.Run) bool {
	routes := d.imageRoutes()
	image := projectImage{project: run.ProjectID, reference: run.Image}
	reported := false
	for candidate := range d.agents {
		reported = reported || routes.holds[candidate][image]
	}
	wanted := &waitingRun{follows: len(run.Files.Needs) > 0}
	for candidate, agent := range d.agents {
		if candidate != key && agent.worksOn(run.Project) && agent.canTake(wanted) && (!reported || routes.holds[candidate][image]) {
			return true
		}
	}
	return false
}

// moveOff is the write that queues the run again, and keeps why.
func (d *AgentDispatch) moveOff(ctx context.Context, key uuid.UUID, finished protocol.Finished) (writtenEnd, error) {
	moved := model.Moved{Agent: key, Reason: d.withPullFailure(key, finished.Outcome.Model()).Summary}
	run, err := d.runs.MoveOffAgent(ctx, finished.Assignment, moved, finished.Fence)
	return writtenEnd{moved: run}, err
}

// movedOff takes a run the record queued again off its agent: the dispatch forgets the
// assignment, the agent gets `settled`, and the run is announced for its next offer, which may
// have come while the assignment was still held and been dropped. Its log's copy stays for the
// next agent's log, its followers waiting on; nothing more of this agent goes into it.
func (d *AgentDispatch) movedOff(ctx context.Context, run model.Run, key uuid.UUID, fence int64) {
	we := wideevent.FromContext(ctx)
	moved := run.Moved()
	we.Bool("run.moved", true).String("run.moved_reason", moved.Reason)
	d.mutex.Lock()
	// A welcome's or a resume's read of the record from before the move still shows the run held.
	d.markEndedMeanwhile(run.ID, endOfRun(run))
	if held, found := d.running[run.ID]; found && held.agent == key && held.fence == fence {
		d.drop(run.ID)
	}
	if current := d.copies[run.ID]; current != nil && current.agent == key && current.fence == fence {
		current.agent = uuid.Nil // until the next agent's assignment takes it (rebindCopy)
	}
	agent := d.agents[key]
	period := d.period
	d.mutex.Unlock()
	if agent != nil {
		d.tellRead(ctx, agent, period, settledFrame(run.ID, fence, run.State, false), &run)
	}
	d.announceMoved(ctx, period, run.ID, 1)
	d.assign()
}

// announceMoved announces the run queued off its agent, the try-th time, and tries again after a
// backoff until it landed or period is over: nothing else reads a queued run unprompted.
func (d *AgentDispatch) announceMoved(ctx context.Context, period uint64, run uuid.UUID, try int) {
	announcing, cancel := d.announcingWithin(ctx, d.attemptTimeout)
	defer cancel()
	err := d.announceQueued(announcing, run)
	if err == nil {
		return
	}
	wideevent.FromContext(ctx).Err("run.announce_error", err).Bool("degraded", true)
	d.afterFunc(retryBackoff(try), func() {
		d.mutex.Lock()
		owned, serving := d.owns(period), d.leadingContext()
		d.mutex.Unlock()
		if !owned {
			return
		}
		we := wideevent.Begin(d.emitter, "run.announce")
		defer we.Emit()
		we.UUID("run.id", run)
		d.announceMoved(wideevent.NewContext(serving, we), period, run, try+1)
	})
}

// movedAlready takes a finished the record refused: where the record shows the run queued off
// this very agent, a write whose answer was lost made it so.
func (d *AgentDispatch) movedAlready(ctx context.Context, key uuid.UUID, finished protocol.Finished) {
	if finished.Unprepared == nil {
		return
	}
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	run, err := d.runs.ByID(reading, finished.Assignment)
	if err == nil && run.State == model.RunStateQueued && run.Moved() != nil && run.Moved().Agent == key {
		d.movedOff(ctx, *run, key, finished.Fence)
	}
}
