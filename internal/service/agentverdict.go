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

// pendingVerdict is an agent's `finished` not written yet: registered before its first attempt
// and tried again with backoff while its connection is current (B66), each attempt bounded. wake
// tries it at once (a resume, a repeated report); stop ends it (the run ended, the connection
// went, another connection reported it).
type pendingVerdict struct {
	key        uuid.UUID
	generation int64
	finished   protocol.Finished
	reports    int // raised with every report, so an attempt knows it wrote the newest
	wake       chan struct{}
	stop       chan struct{}
}

// report registers the agent's `finished` and writes it; a report of a run already registered for
// this connection only wakes its attempts, with the newer report.
func (d *AgentDispatch) report(key uuid.UUID, generation int64, finished protocol.Finished) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.ctx == nil {
		return // not dispatching yet: the agent reports again after its next reconnect
	}
	if current := d.verdicts[finished.Run]; current != nil && current.key == key && current.generation == generation {
		current.finished = finished
		current.reports++
		signal(current.wake)
		return
	}
	d.dropVerdict(finished.Run)
	verdict := &pendingVerdict{key: key, generation: generation, finished: finished, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	d.verdicts[finished.Run] = verdict
	go d.finish(d.ctx, finished.Run, verdict)
}

// dropVerdict ends the run's pending verdict; the caller holds the mutex.
func (d *AgentDispatch) dropVerdict(run uuid.UUID) {
	if verdict := d.verdicts[run]; verdict != nil {
		close(verdict.stop)
		delete(d.verdicts, run)
	}
}

// finish writes a registered verdict guarded by its agent and fence (B83, B86), attempt after
// attempt with backoff for as long as its connection is current; an attempt the record refuses
// for an assignment it has moved past (a repeated `finished`) is answered `settled`.
func (d *AgentDispatch) finish(ctx context.Context, run uuid.UUID, verdict *pendingVerdict) {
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
			d.forget(run, verdict)
			we.Failure(errAgentGone) // the agent reports again after its reconnect (B86)
			return
		}
		err := d.writeVerdict(ctx, verdict.key, finished)
		if err != nil && d.reportedAgain(verdict, reports) {
			continue // a newer report came meanwhile: it is written next, at once
		}
		switch {
		case err == nil:
			d.forget(run, verdict)
			we.Success()
			return
		case errors.Is(err, model.ErrConflict):
			d.forget(run, verdict)
			d.settleRepeated(ctx, verdict.key, verdict.generation, finished)
			we.Bool("run.finish_repeated", true).Success()
			return
		case finalError(err):
			d.forget(run, verdict)
			we.Failure(err)
			return
		}
		we.Err("run.finish_error", err)
		backoff := time.NewTimer(retryBackoff(attempt))
		select {
		case <-ctx.Done():
			backoff.Stop()
			we.Failure(ctx.Err())
			return
		case <-verdict.stop:
			backoff.Stop()
			we.Success() // ended elsewhere: the run ended, or the connection went
			return
		case <-verdict.wake:
			backoff.Stop()
		case <-backoff.C:
		}
	}
}

// reportedAgain says whether the verdict was reported again since reports.
func (d *AgentDispatch) reportedAgain(verdict *pendingVerdict, reports int) bool {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return verdict.reports != reports
}

// writeVerdict is one attempt of a verdict's write, fenced and bounded.
func (d *AgentDispatch) writeVerdict(ctx context.Context, key uuid.UUID, finished protocol.Finished) error {
	writing, release := d.hub.fence(ctx)
	defer release()
	attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
	defer cancel()
	_, err := d.runs.FinishOnAgent(attempt, finished.Run, model.AgentVerdict{
		Agent: key, Fence: finished.Fence, Digest: finished.Digest,
		Outcome: model.Outcome{Verdict: model.Verdict(finished.Outcome.Verdict), ExitCode: finished.Outcome.ExitCode, Summary: finished.Outcome.Summary},
	})
	return err
}

// forget removes the verdict from the register if it is still the run's.
func (d *AgentDispatch) forget(run uuid.UUID, verdict *pendingVerdict) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.verdicts[run] == verdict {
		delete(d.verdicts, run)
	}
}

// settleRepeated answers a `finished` the record refused with `settled`, if the record has moved
// past its assignment (B86); a report of another agent's run is answered nothing.
func (d *AgentDispatch) settleRepeated(ctx context.Context, key uuid.UUID, generation int64, finished protocol.Finished) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	run, err := d.runs.ByID(reading, finished.Run)
	if err != nil {
		wideevent.FromContext(ctx).Err("run.settle_error", err)
		return
	}
	frame, done := settledOf(*run, key, finished.Fence) // another agent's running run: nothing to settle
	if !done {
		return
	}
	d.mutex.Lock()
	agent, found := d.agents[key]
	d.mutex.Unlock()
	if found && agent.generation == generation {
		agent.send(frame)
	}
}

// errAgentGone is a write for a connection that is no agent's current one any more.
var errAgentGone = errors.New("the agent's connection ended")
