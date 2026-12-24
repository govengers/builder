package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/protocol"
	"github.com/govengers/builder/internal/model"
)

// confirmDrained sets out to say to a draining agent, once on its connection, that no assignment
// comes any more (B153). Only the active leader says so (a paused server's answers may be lost, and
// it cannot read the record), only after its welcome, only while none of the agent's assignments is
// being written, and only after the connection was reconciled with the record (reconcileDrain). Whatever held it back
// calls again when it ends: a write, a pause, the start of the dispatch, the start of a leading.
func (d *AgentDispatch) confirmDrained(key uuid.UUID) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.confirmDrainedLocked(d.agents[key])
}

// confirmDrainedLocked is confirmDrained for a caller that holds the mutex.
func (d *AgentDispatch) confirmDrainedLocked(agent *dispatchedAgent) {
	if agent == nil || !agent.draining || agent.confirmed || agent.confirming || !d.confirms(agent) {
		return
	}
	agent.confirming = true
	go d.reconcileDrain(d.leadingContext(), agent)
}

// confirms says whether the agent's connection can be told now; the caller holds the mutex.
func (d *AgentDispatch) confirms(agent *dispatchedAgent) bool {
	// the dispatch resumes before the server leads again: a resume that fails pauses it once more
	return agent.welcomed && d.ctx != nil && d.ctx.Err() == nil && !d.paused && d.hub.Admit() == nil &&
		d.agents[agent.key] == agent && d.inflight[agent.key] == 0
}

// Leading implements AgentObserver: what waited for the server to lead is answered.
func (d *AgentDispatch) Leading() { d.confirmAllDrained() }

// confirmAllDrained is confirmDrained for every connected agent.
func (d *AgentDispatch) confirmAllDrained() {
	d.mutex.Lock()
	keys := make([]uuid.UUID, 0, len(d.agents))
	for key := range d.agents {
		keys = append(keys, key)
	}
	d.mutex.Unlock()
	for _, key := range keys {
		d.confirmDrained(key)
	}
}

// reconcileDrain reads the agent's runs from the record and delivers every assignment of its
// session the connection lacks, one whose commit's answer was lost among them; once a read finds
// none, and nothing was written or paused since it began, `drained` follows the assigns. A read
// that comes back full may not be all the agent holds, so it is answered with nothing but a
// degraded event, until a later write, pause or report reads fewer. A read
// that fails is tried again with backoff while the connection can be told.
func (d *AgentDispatch) reconcileDrain(ctx context.Context, agent *dispatchedAgent) {
	we := wideevent.Begin(d.emitter, "agent.drained")
	defer we.Emit()
	we.UUID("agent.key", agent.key).Int64("agent.generation", agent.generation)
	for attempt := 1; ; {
		d.mutex.Lock()
		if !d.confirms(agent) {
			agent.confirming = false
			d.mutex.Unlock()
			we.Success()
			return
		}
		writes, pauses := agent.writes, d.pauses
		d.mutex.Unlock()
		done, err := d.answerDrain(ctx, agent, writes, pauses)
		if errors.Is(err, errTooManyHeld) {
			we.Bool("degraded", true).String("agent.drain.refused", err.Error()).Success()
			return
		}
		if done {
			we.Success()
			return
		}
		if err == nil {
			continue
		}
		we.Bool("degraded", true).String("agent.drain.read_error", err.Error())
		select {
		case <-ctx.Done():
		case <-time.After(d.verdictBackoff(attempt)):
		}
		attempt++
	}
}

// errTooManyHeld is an agent that holds as many runs as one read answers, or more.
var errTooManyHeld = fmt.Errorf("the agent holds %d runs or more, more than one read of the record answers", model.RunningOfAgentMaximum)

// answerDrain is one look at the record: it delivers what the connection lacks, or, where it lacks
// nothing and the look still holds, sends `drained` and says so.
func (d *AgentDispatch) answerDrain(ctx context.Context, agent *dispatchedAgent, writes, pauses int) (bool, error) {
	defer d.beginRead()()
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	running, err := d.runningOf(reading, agent.key)
	if err != nil {
		return false, err
	}
	full := len(running) >= model.RunningOfAgentMaximum // before the delete, which shortens running
	d.mutex.Lock()
	if !d.confirms(agent) || agent.writes != writes || d.pauses != pauses {
		d.mutex.Unlock()
		return false, nil
	}
	if sent, err := d.deliverOneLacking(agent, running); sent {
		return false, err
	}
	if len(agent.withheld) > 0 {
		agent.confirming = false // not drained: Reconsider sends them and looks again
		d.mutex.Unlock()
		return true, nil
	}
	if full {
		agent.confirming = false
		d.mutex.Unlock()
		return false, errTooManyHeld
	}
	agent.confirmed, agent.confirming = true, false
	agent.sending.Lock()
	d.mutex.Unlock()
	// the wait for the turn to send may have outlasted the leadership
	leading := d.hub.Admit() == nil
	if leading {
		agent.sendLocked(protocol.Drained{Type: protocol.TypeDrained})
	}
	agent.sending.Unlock()
	if !leading {
		d.mutex.Lock()
		agent.confirmed, agent.confirming = false, true // the next look ends it, or answers if the server leads again
		d.mutex.Unlock()
	}
	return leading, nil
}

// deliverOneLacking sends one assignment of the agent's session its connection lacks, a command's run
// of the read or a build's or unit's the dispatch holds, and says whether it did. The caller holds
// the mutex, which is released if, and only if, one was sent.
func (d *AgentDispatch) deliverOneLacking(agent *dispatchedAgent, running []model.Run) (bool, error) {
	for _, run := range running {
		if run.IsUnits() || !run.TakenBy(agent.session) || agent.delivered.has(run.ID, run.Fence()) || !d.registerRun(run, agent.key) {
			continue
		}
		d.queue.remove(run.ID)
		if _, sent, err := d.sendHeld(agent, run.ID); sent {
			return true, err
		}
	}
	for id := range d.units {
		if _, sent, err := d.sendHeld(agent, id); sent {
			return true, err
		}
	}
	return false, nil
}
