package service

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// The bounds of a running run on an agent beside its recipe's timeout (B85's backstop): the
// agent bounds a cold preparation at 10 minutes, so 15 before and 5 after.
const (
	backstopBefore = 15 * time.Minute
	backstopAfter  = 5 * time.Minute
)

// armGrace arms the agent's grace from now (B85): the later of the end of its connection and the
// leader's acquisition, whichever the caller stands at. The caller holds the mutex.
func (d *AgentDispatch) armGrace(key uuid.UUID) {
	d.disarmGrace(key)
	d.graces[key] = d.afterFunc(d.hub.Grace(), func() { d.graceEnded(key) })
}

// disarmGrace stops the agent's grace; the caller holds the mutex.
func (d *AgentDispatch) disarmGrace(key uuid.UUID) {
	if stop, armed := d.graces[key]; armed {
		stop()
		delete(d.graces, key)
	}
}

// graceEnded gives the agent's running runs away (`errored` "lost the agent", B85), unless the
// agent connected meanwhile or the server is paused (the resume arms the grace again from its
// acquisition).
func (d *AgentDispatch) graceEnded(key uuid.UUID) {
	d.mutex.Lock()
	delete(d.graces, key)
	_, connected := d.agents[key]
	ctx := d.ctx
	if ctx == nil && !connected && !d.paused {
		d.graces[key] = d.afterFunc(assignRetry, func() { d.graceEnded(key) }) // Run has not begun yet
	}
	skip := connected || d.paused || ctx == nil
	d.mutex.Unlock()
	if skip {
		return
	}
	d.giveUpAll(ctx, key, model.SummaryLostAgent, true)
}

// armBackstop arms the run's backstop (B85): its start plus 15 minutes, its recipe's timeout and 5
// minutes; a run still running on its agent then is `errored` "the agent did not report". The
// caller holds the mutex.
func (d *AgentDispatch) armBackstop(run model.Run) {
	if run.AgentID == nil || run.StartedAt == nil {
		return
	}
	d.armBackstopIn(run.ID, *run.AgentID, run.AssignmentFence, time.Until(run.StartedAt.Add(backstopBefore+run.Recipe.Timeout+backstopAfter)))
}

// armBackstopIn arms the backstop of the run's assignment of fence after delay; the caller holds
// the mutex.
func (d *AgentDispatch) armBackstopIn(id, key uuid.UUID, fence int64, delay time.Duration) {
	d.disarmBackstop(id)
	d.backstops[id] = d.afterFunc(max(delay, 0), func() {
		d.mutex.Lock()
		delete(d.backstops, id)
		ctx, paused := d.ctx, d.paused
		if ctx == nil && !paused {
			d.armBackstopIn(id, key, fence, assignRetry) // Run has not begun yet
		}
		d.mutex.Unlock()
		if ctx != nil && !paused {
			go d.giveUp(ctx, runEnd{run: id, agent: key, fence: fence, summary: model.SummaryAgentDidNotReport, timed: true})
		}
	})
}

// disarmBackstop stops the run's backstop; the caller holds the mutex.
func (d *AgentDispatch) disarmBackstop(run uuid.UUID) {
	if stop, armed := d.backstops[run]; armed {
		stop()
		delete(d.backstops, run)
	}
}

// armFromRecord arms, from the record's running runs of agents, the grace of every agent without
// a connection and the backstop of every run (B85): at the start and at every resume, never from
// memory. The caller holds the mutex.
func (d *AgentDispatch) armFromRecord(running []model.Run) {
	disconnected := map[uuid.UUID]bool{}
	for _, run := range running {
		if run.AgentID == nil {
			continue
		}
		d.armBackstop(run)
		if _, connected := d.agents[*run.AgentID]; !connected {
			disconnected[*run.AgentID] = true
		}
	}
	for key := range disconnected {
		d.armGrace(key)
	}
}

// Revoked implements AgentObserver: the running runs of an agent whose key was revoked are
// `errored` "the agent's key was revoked" at once, without the grace (B82).
func (d *AgentDispatch) Revoked(key uuid.UUID) {
	d.mutex.Lock()
	d.disarmGrace(key)
	ctx := d.ctx
	d.mutex.Unlock()
	if ctx != nil {
		go d.giveUpAll(ctx, key, model.SummaryAgentRevoked, false)
	}
}

// giveUpAll gives up every running run of the agent with summary.
func (d *AgentDispatch) giveUpAll(ctx context.Context, key uuid.UUID, summary string, timed bool) {
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	running, err := d.runs.RunningOfAgent(reading, key)
	cancel()
	if err != nil {
		we := wideevent.Begin(d.emitter, "agent.give_up")
		we.UUID("agent.key", key).String("run.summary", summary).Failure(err)
		we.Emit()
		if timed {
			d.mutex.Lock()
			if _, connected := d.agents[key]; !connected && !d.paused {
				d.graces[key] = d.afterFunc(retryBackoff(1), func() { d.graceEnded(key) })
			}
			d.mutex.Unlock()
		}
		return
	}
	for _, run := range running {
		d.giveUp(ctx, runEnd{run: run.ID, agent: key, fence: run.AssignmentFence, summary: summary, timed: timed})
	}
}

// runEnd is a run the leader ends without its agent's verdict: the agent's assignment of fence,
// the summary, and whether a deadline decided it (the grace, the backstop).
type runEnd struct {
	run, agent uuid.UUID
	fence      int64
	summary    string
	timed      bool
}

// giveUp finishes the run of the agent's assignment `errored` with its summary, guarded by state,
// agent and fence (B83: never twice), tried again with backoff; a timed end stops in a pause,
// since the resume arms its deadline again, and the grace's when the agent connected again.
func (d *AgentDispatch) giveUp(ctx context.Context, end runEnd) {
	run, key, fence, summary, timed := end.run, end.agent, end.fence, end.summary, end.timed
	we := wideevent.Begin(d.emitter, "run.give_up")
	defer we.Emit()
	we.UUID("run.id", run).UUID("agent.key", key).Int64("run.fence", fence).String("run.summary", summary)
	ctx = wideevent.NewContext(ctx, we)
	errStopped := errors.New("stopped: paused, or the agent is back")
	attempts, err := retry(ctx, func() error {
		if timed {
			d.mutex.Lock()
			_, connected := d.agents[key]
			stopped := d.paused || (connected && summary == model.SummaryLostAgent)
			d.mutex.Unlock()
			if stopped {
				return errStopped
			}
		}
		writing, release := d.hub.fence(ctx)
		defer release()
		attempt, cancel := context.WithTimeout(writing, d.attemptTimeout)
		defer cancel()
		_, err := d.runs.GiveUpOnAgent(attempt, run, key, fence, summary)
		return err
	}, func(err error) bool { return finalError(err) || errors.Is(err, errStopped) })
	we.Int("run.give_up_attempts", attempts)
	switch {
	case err == nil:
		d.metrics.lost.WithLabelValues(lostReasons[summary]).Inc()
		we.Success()
	case errors.Is(err, model.ErrConflict), errors.Is(err, errStopped):
		we.Bool("run.give_up_moot", true).Success() // the run ended or moved meanwhile
	default:
		we.Failure(err)
	}
}

// helloActions are what a hello decides about the runs of its agent beside the welcome (B85,
// B86): verdicts to record, runs to give up with their summaries, and the runs no welcome
// delivers.
type helloActions struct {
	verdicts []protocol.Finished
	giveUps  []runEnd
	excluded map[uuid.UUID]bool
}

// reconcileHello decides about the agent's running runs at its hello (B86): a held outcome of a
// running assignment of the agent is recorded, whatever its session; an `abandoned` run is
// `errored` "lost the agent" (B85); a running run of another session that the agent neither holds
// with an outcome nor abandoned is `errored` "the agent restarted". The hello of a session an
// admin forgot records nothing: every running run of the agent is `errored` "lost the agent", and
// each run it holds is told to stop (B85).
func reconcileHello(hello model.AgentConnection, running []model.Run) helloActions {
	actions := helloActions{excluded: map[uuid.UUID]bool{}}
	if hello.Forgotten {
		for _, run := range running {
			actions.giveUps = append(actions.giveUps, runEnd{run: run.ID, fence: run.AssignmentFence, summary: model.SummaryLostAgent})
			actions.excluded[run.ID] = true
		}
		return actions
	}
	for _, run := range running {
		held := slices.IndexFunc(hello.Holding, func(held model.HeldRun) bool { return held.Run == run.ID && held.Fence == run.AssignmentFence })
		abandoned := slices.ContainsFunc(hello.Abandoned, func(stopped model.HeldRun) bool {
			return stopped.Run == run.ID && stopped.Fence == run.AssignmentFence
		})
		sameSession := run.AgentSession != nil && *run.AgentSession == hello.Session
		switch {
		case held >= 0 && hello.Holding[held].Verdict != nil:
			actions.verdicts = append(actions.verdicts, finishedOf(run.ID, *hello.Holding[held].Verdict))
			actions.excluded[run.ID] = true
		case abandoned:
			actions.giveUps = append(actions.giveUps, runEnd{run: run.ID, fence: run.AssignmentFence, summary: model.SummaryLostAgent})
			actions.excluded[run.ID] = true
		case !sameSession:
			actions.giveUps = append(actions.giveUps, runEnd{run: run.ID, fence: run.AssignmentFence, summary: model.SummaryAgentRestarted})
			actions.excluded[run.ID] = true
		}
	}
	return actions
}

// finishedOf is the `finished` a held outcome stands for.
func finishedOf(run uuid.UUID, verdict model.AgentVerdict) protocol.Finished {
	return protocol.Finished{
		Type: protocol.TypeFinished, Run: run, Fence: verdict.Fence, Digest: verdict.Digest,
		Outcome: protocol.Outcome{Verdict: string(verdict.Outcome.Verdict), ExitCode: verdict.Outcome.ExitCode, Summary: verdict.Outcome.Summary},
	}
}

// act carries out a hello's decisions once its connection is registered: the verdicts go through
// the register of agentverdict.go, the give-ups are written on their own.
func (d *AgentDispatch) act(key uuid.UUID, generation int64, actions helloActions) {
	for _, finished := range actions.verdicts {
		d.report(key, generation, finished)
	}
	d.mutex.Lock()
	ctx := d.ctx
	d.mutex.Unlock()
	if ctx == nil {
		return
	}
	for _, next := range actions.giveUps {
		next.agent = key
		go d.giveUp(ctx, next)
	}
}
