package service

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/runlog"
)

// pendingVerdict is an agent's `finished` not written yet: registered before its first attempt
// and tried again with backoff while its connection is current (B66), each attempt bounded. wake
// tries it at once (a resume, a repeated report); stop ends it (the run ended, the connection
// went, another connection reported it).
type pendingVerdict struct {
	key        uuid.UUID
	generation int64
	finished   protocol.Finished
	results    json.RawMessage // its unitResults' payload, nil for none (B123)
	reported   time.Time       // the leader's receipt of the first report (B99)
	reports    int             // raised with every report, so an attempt knows it wrote the newest
	wake       chan struct{}
	stop       chan struct{}
}

// verdictKey is a pending verdict's run and the agent that reported it: one agent's report never
// touches another's.
type verdictKey struct {
	run, agent uuid.UUID
}

// report registers the agent's `finished` and writes it. A report of a run the agent registered on
// the same connection only wakes its attempts, with the newer report; one of a newer connection of
// the agent supersedes it; one of an older connection is dropped (the newer one reports again).
// Another agent's report is a registration of its own, which the record refuses (B83).
func (d *AgentDispatch) report(key uuid.UUID, generation int64, finished protocol.Finished, results json.RawMessage) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ctx == nil {
		return // not dispatching yet: the agent reports again after its next reconnect
	}
	d.declareOutcome(settlePair{agent: key, assignment: finished.Assignment, fence: finished.Fence}, generation, finished.LogBytes)
	d.tellWholeLocked(key, finished)
	if pending := d.forgetting[key]; pending != nil && pending.runs[finished.Assignment] {
		return // a forgotten assignment: given up, its report refused (B85); settled follows the end
	}
	registered := verdictKey{run: finished.Assignment, agent: key}
	if current := d.verdicts[registered]; current != nil {
		switch {
		case generation < current.generation:
			return
		case generation == current.generation:
			current.finished, current.results = finished, results
			current.reports++
			signal(current.wake)
			return
		}
		d.dropVerdict(registered)
	}
	verdict := &pendingVerdict{
		key: key, generation: generation, finished: finished, results: results, reported: time.Now(), wake: make(chan struct{}, 1), stop: make(chan struct{}),
	}
	d.verdicts[registered] = verdict
	go d.finish(d.leadingContext(), registered, verdict)
}

// tellWholeLocked tells the copies of a log that is whole as its agent reports it finished, before
// the verdict is written; the caller holds the mutex. Any other end is named by the leader's look
// at the record (EndedLogs.Sweep).
func (d *AgentDispatch) tellWholeLocked(key uuid.UUID, finished protocol.Finished) {
	held, found := d.running[finished.Assignment]
	if d.mender == nil || d.mender.copies == nil || !found || held.agent != key || held.fence != finished.Fence {
		return
	}
	generation := d.generationOf(finished.Assignment, held.fence)
	size := d.logSizeLocked(finished.Assignment, generation)
	if size > 0 && size >= min(finished.LogBytes, d.logs.CopyBound()) {
		d.mender.copies.FilePut(runlog.Name(finished.Assignment, generation), size)
	}
}

// dropVerdict ends a pending verdict; the caller holds the mutex.
func (d *AgentDispatch) dropVerdict(registered verdictKey) {
	if verdict := d.verdicts[registered]; verdict != nil {
		close(verdict.stop)
		delete(d.verdicts, registered)
	}
}

// dropVerdicts ends every pending verdict of the run: it ended. The caller holds the mutex.
func (d *AgentDispatch) dropVerdicts(run uuid.UUID) {
	for registered := range d.verdicts {
		if registered.run == run {
			d.dropVerdict(registered)
		}
	}
}

// finish writes a registered verdict guarded by its agent and fence (B83, B86), attempt after
// attempt with backoff for as long as its connection is current; an attempt the record refuses
// for an assignment it has moved past (a repeated `finished`) is answered `settled`.
func (d *AgentDispatch) finish(ctx context.Context, registered verdictKey, verdict *pendingVerdict) {
	run := registered.run
	we := wideevent.Begin(d.emitter, "run.agent_finish")
	defer we.Emit()
	we.UUID("run.id", run).UUID("agent.key", verdict.key)
	ctx = wideevent.NewContext(ctx, we)
	for attempt := 1; ; attempt++ {
		d.mutex.Lock()
		finished, reports := verdict.finished, verdict.reports
		d.mutex.Unlock()
		we.Int64("run.fence", finished.Fence).String("run.verdict", finished.Outcome.Verdict).Int("run.finish_attempts", attempt)
		if !d.hub.Current(verdict.key, verdict.generation) {
			d.forget(registered, verdict)
			we.Failure(errAgentGone) // the agent reports again after its reconnect (B86)
			return
		}
		current := d.copyOf(run) // before its size: a copy replaced meanwhile is asked nothing
		if copied, needed := d.copySize(run), d.logNeeded(verdict.key, finished); copied < needed {
			// B89: the verdict is written once the copy has the log it reports.
			d.askResend(verdict.key, run, copied, current)
			we.Int64("run.log_copied", copied)
			if !d.awaitVerdict(ctx, verdict, attempt) {
				return
			}
			continue
		}
		finished = unpreparedErrored(finished)
		moving := d.movesOff(verdict.key, finished)
		if finished.LogBytes == 0 && !moving { // a moved run's log is its next agent's to write
			d.keepEmptyLog(verdict.key, run, finished.Fence)
		}
		written, err := d.writeVerdict(ctx, verdict, finished, moving)
		if err != nil && d.reportedAgain(verdict, reports) {
			continue // a newer report came meanwhile: it is written next, at once
		}
		if d.verdictDone(ctx, registered, verdict, finished, writtenVerdict{end: written, err: err, reports: reports}) {
			return
		}
		we.Err("run.finish_error", err)
		if !d.awaitVerdict(ctx, verdict, attempt) {
			return
		}
	}
}

// verdictDone takes a verdict's attempt that wrote, or that the record refused for good, and says
// whether the verdict is done: written (a build's or unit's settled at once, an M3 run's by its
// run's end), refused for an assignment the record moved past (settled), or failed for good. A
// refusal or failure speaks of the report that was written alone: another one that came since
// stays registered, and the verdict is not done.
func (d *AgentDispatch) verdictDone(
	ctx context.Context, registered verdictKey, verdict *pendingVerdict, finished protocol.Finished, written writtenVerdict,
) bool {
	we := wideevent.FromContext(ctx)
	run, err := registered.run, written.err
	if d.late(ctx, verdict.key) {
		d.forget(registered, verdict) // the agent says it again
		return true
	}
	_, unit := d.unitAssignment(run)
	done := true
	switch {
	case err == nil:
		d.forget(registered, verdict)
		switch {
		case written.end.assignment != nil:
			d.unitEnded(*written.end.assignment, verdict.key, finished.Fence)
		case written.end.run != nil:
			d.learntEnd(run, endOfRun(*written.end.run))
		case written.end.moved != nil:
			d.movedOff(ctx, *written.end.moved, verdict.key, finished.Fence)
		}
		we.Success()
	case unit && errors.Is(err, model.ErrConflict):
		return d.unitRefused(ctx, registered, verdict, finished, written.reports)
	case errors.Is(err, model.ErrConflict) || errors.Is(err, model.ErrNotFound):
		d.markAsRecorded(ctx, run)
		// A run the record moved past, or an assignment the dispatch no longer has (a build's or
		// unit's that ended): the record says which, and an ended one is settled.
		done = d.forgetUnlessReported(registered, verdict, written.reports, finished)
		d.movedAlready(ctx, verdict.key, finished)
		if !d.settleRepeated(ctx, verdict.key, verdict.generation, finished) && errors.Is(err, model.ErrNotFound) {
			we.Failure(err)
			break
		}
		we.Bool("run.finish_repeated", true).Success()
	case finalError(err):
		done = d.forgetUnlessReported(registered, verdict, written.reports, finished)
		we.Failure(err)
	default:
		return false
	}
	return done
}

// unitRefused takes a build's or unit's verdict its guard refused, by what the record shows: an
// ended one is settled under the fence the agent named; one still held is another fence's or
// agent's report, answered nothing. It says whether the verdict is done: not while the read fails,
// nor when the agent reported something else since reports.
func (d *AgentDispatch) unitRefused(ctx context.Context, registered verdictKey, verdict *pendingVerdict, finished protocol.Finished, reports int) bool {
	we := wideevent.FromContext(ctx)
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	assignment, err := d.readAssignment(reading, registered.run)
	if err != nil {
		we.Err("run.settle_error", err)
		return false
	}
	done := d.forgetUnlessReported(registered, verdict, reports, finished)
	if assignment.Held() {
		if assignment.Agent != verdict.key || assignment.Fence != finished.Fence {
			d.forgetUndue(settlePair{agent: verdict.key, assignment: registered.run, fence: finished.Fence}, verdict.generation)
		}
		we.Bool("run.finish_refused", true).Success()
		return done
	}
	d.readUnitEnded(ctx, *assignment, verdict.key, finished.Fence)
	we.Bool("run.finish_repeated", true).Success()
	return done
}

// awaitVerdict waits before a verdict's next attempt: its backoff, or a wake (a resume, a newer
// report, more of the copy); false when the verdict ends meanwhile: the server stops, or it ended
// elsewhere (the run ended, the connection went).
func (d *AgentDispatch) awaitVerdict(ctx context.Context, verdict *pendingVerdict, attempt int) bool {
	backoff := time.NewTimer(d.verdictBackoff(attempt))
	defer backoff.Stop()
	select {
	case <-ctx.Done():
		wideevent.FromContext(ctx).Failure(ctx.Err())
		return false
	case <-verdict.stop:
		wideevent.FromContext(ctx).Success()
		return false
	case <-verdict.wake:
	case <-backoff.C:
	}
	return true
}

// reportedAgain says whether the verdict was reported again since reports.
func (d *AgentDispatch) reportedAgain(verdict *pendingVerdict, reports int) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return verdict.reports != reports
}

// writtenVerdict is what a verdict's write answered.
type writtenVerdict struct {
	end writtenEnd
	err error
	// reports is how often the verdict had been reported when the written report was taken.
	reports int
}

// writtenEnd is the row a verdict's write left: a build's or unit's assignment, or an M3 run.
type writtenEnd struct {
	assignment *model.Assignment
	run        *model.Run
	moved      *model.Run // queued again for another agent (agentmove.go)
}

// withPullFailure names, for a run that ended without its image, why the agent's pull of it failed,
// as its newest report says it (B145).
func (d *AgentDispatch) withPullFailure(agent uuid.UUID, outcome model.Outcome) model.Outcome {
	if image, missing := strings.CutPrefix(outcome.Summary, model.SummaryImageMissing); missing {
		if reason := d.hub.pool.PullFailure(agent, image); reason != "" {
			outcome.Summary = model.SummaryLine(model.SummaryImageNotPulled + reason)
		}
	}
	return outcome
}

// withFirstReason names, for a moved run whose second agent could not prepare its sandbox either,
// what both said.
func (d *AgentDispatch) withFirstReason(finished protocol.Finished, outcome model.Outcome) model.Outcome {
	if finished.Unprepared == nil {
		return outcome
	}
	d.mutex.Lock()
	moved := d.commands[finished.Assignment].Moved()
	d.mutex.Unlock()
	if moved != nil {
		outcome.Summary = model.BothReasons(outcome.Summary, *moved)
	}
	return outcome
}

// writeVerdict is one attempt of a verdict's write, fenced and bounded.
func (d *AgentDispatch) writeVerdict(ctx context.Context, verdict *pendingVerdict, finished protocol.Finished, moving bool) (writtenEnd, error) {
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	if moving {
		return d.moveOff(attempt, verdict.key, finished)
	}
	agentStages, err := model.ParseAgentStages(finished.Stages)
	if err != nil { // the verdict is recorded all the same, without the agent's times
		wideevent.FromContext(ctx).Err("run.agent_stages_error", err).Bool("degraded", true)
	}
	load, err := model.ParseLoad(finished.Load)
	if err != nil { // as the stages: the verdict counts without it
		wideevent.FromContext(ctx).Err("run.load_error", err).Bool("degraded", true)
	}
	reported := model.AgentVerdict{
		Agent: verdict.key, Fence: finished.Fence, Digest: finished.Digest, LogBytes: finished.LogBytes,
		Outcome:     d.withFirstReason(finished, d.withPullFailure(verdict.key, finished.Outcome.Model())),
		Stages:      model.Stages{Delivered: d.delivered(finished.Assignment), Reported: new(verdict.reported), Agent: agentStages},
		SandboxKind: d.sandboxKind(finished.Assignment), Load: load,
	}
	if _, unit := d.unitAssignment(finished.Assignment); unit { // a build's or unit's: its run runs on
		ended, err := d.finishUnit(attempt, finished.Assignment, reported, d.decidedOf(verdict.results))
		return writtenEnd{assignment: ended}, err
	}
	written, err := d.finishOnAgent(attempt, finished.Assignment, reported)
	if err == nil {
		d.stages.ObserveStages(wideevent.FromContext(ctx), written) // B99: with the stages the leader saw
	}
	return writtenEnd{run: written}, err
}

// forget removes the verdict from the register if it is still the one there.
func (d *AgentDispatch) forget(registered verdictKey, verdict *pendingVerdict) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.verdicts[registered] == verdict {
		delete(d.verdicts, registered)
	}
}

// forgetUnlessReported is forget for the report written, which the record refused. Another one
// the agent sent since reports, as of another fence, stays to be written; a repeat of the same
// one would only be refused again. It says whether it forgot.
func (d *AgentDispatch) forgetUnlessReported(registered verdictKey, verdict *pendingVerdict, reports int, written protocol.Finished) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.verdicts[registered] != verdict {
		return true
	}
	if verdict.reports != reports && !reflect.DeepEqual(verdict.finished, written) {
		return false
	}
	delete(d.verdicts, registered)
	return true
}

// settleRepeated answers a `finished` the record refused with `settled`, if the record has moved
// past its assignment (B86), an M3 run's or a build's or unit's alike (readEnd); a report of
// another agent's run is answered nothing. It says whether the record knows the assignment.
func (d *AgentDispatch) settleRepeated(ctx context.Context, key uuid.UUID, generation int64, finished protocol.Finished) bool {
	period := d.periodSoFar()
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	run, _, err := d.readEnd(reading, finished.Assignment)
	if err != nil {
		wideevent.FromContext(ctx).Err("run.settle_error", err)
		return false
	}
	frame, done := settledOf(*run, key, finished.Fence) // another agent's running run: nothing to settle
	if !done {
		if anothers(*run, key, finished.Fence) {
			d.forgetUndue(settlePair{agent: key, assignment: finished.Assignment, fence: finished.Fence}, generation)
		}
		return true
	}
	d.mutex.Lock()
	agent, found := d.agents[key]
	overtaken := d.overtaken(period)
	d.mutex.Unlock()
	// Overtaken, tell has the connection of now ask anew, whichever one reported.
	if found && (agent.generation == generation || overtaken) {
		d.tellRead(ctx, agent, period, frame, run)
	}
	return true
}

// errAgentGone is a write for a connection that is no agent's current one any more.
var errAgentGone = errors.New("the agent's connection ended")
