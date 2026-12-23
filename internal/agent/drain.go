package agent

import (
	"context"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/pods"
	"github.com/govengers/builder/internal/agent/runs"
)

// drainSayer is a runtime under which an agent that ended is started again, so a drained one stays
// and says that it is drained (B153). Docker's runtime is none: its drained agent ends.
type drainSayer interface {
	SayDrained(ctx context.Context, drained bool) error
}

var _ drainSayer = (*pods.Pods)(nil)

// The waits after a failure to say whether the agent is drained.
const (
	sayRetry    = time.Second
	sayRetryCap = 30 * time.Second
)

// drain takes the agent out of service and waits until it may end (runs.Machine.Drained), or ctx
// or running ends: ctx's end is the usual stop, which ends what still runs.
func (h *Host) drain(ctx, running context.Context, machine *runs.Machine) {
	we := wideevent.Begin(h.options.Emitter, "agent.drain")
	defer we.Emit()
	waiting, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(running, cancel)() // a bare cancel: it cannot fail
	machine.Drain()
	connection := h.socket.Load() // stored before the tasks start
	if err := machine.Drained(waiting, connection.Connected); err != nil {
		we.Bool("agent.drain.cut_short", true)
		return
	}
	h.drained.Store(true)
	we.Success()
}

// say tells through sayer whether the agent is drained, again after each failure, until it is
// told, ctx or running ends, or giveUp closes.
func (h *Host) say(ctx, running context.Context, sayer drainSayer, drained bool, giveUp <-chan struct{}) {
	we := wideevent.Begin(h.options.Emitter, "agent.drain_mark")
	defer we.Emit()
	we.Bool("agent.drain_mark.drained", drained)
	waiting, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(running, cancel)() // a bare cancel: it cannot fail
	for failures, wait := 0, sayRetry; ; failures, wait = failures+1, min(2*wait, sayRetryCap) {
		err := sayer.SayDrained(waiting, drained)
		if err == nil {
			we.Int("agent.drain_mark.failures", failures)
			we.Success()
			return
		}
		select {
		case <-time.After(wait):
			continue
		case <-waiting.Done():
		case <-giveUp:
		}
		we.Bool("degraded", true).Failure(err)
		return
	}
}
