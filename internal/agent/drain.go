package agent

import (
	"context"
	"errors"
	"fmt"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/pods"
	"github.com/govengers/builder/internal/agent/runs"
)

// drainSayer is a runtime under which an agent that ended is started again, so a drained one stays
// and says that it is drained (B153). Docker's runtime is none: its drained agent ends.
type drainSayer interface {
	// SayDrained says of the agent that it is drained, or, false, that it drains.
	SayDrained(ctx context.Context, drained bool) error
	// DrainAsked says whether either was said before: a drain outlives the agent's container, so
	// one that was restarted drains again until an operator replaces its pod.
	DrainAsked(ctx context.Context) (bool, error)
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

// restore gives machine what the agent held before it was started (B86), and answers what drains
// it: the Drain of the options, or, under a sayer whose pod is marked, a drain that machine has
// from now on, so its first hello says draining (B153).
func (h *Host) restore(ctx context.Context, sayer drainSayer, machine *runs.Machine) (<-chan struct{}, error) {
	if err := machine.Restore(); err != nil {
		return nil, err
	}
	if sayer == nil {
		return h.options.Drain, nil
	}
	asked, err := h.drainAsked(ctx, sayer)
	if err != nil || !asked {
		return h.options.Drain, err
	}
	machine.Drain()
	again := make(chan struct{})
	close(again)
	return again, nil
}

// drainAndStay drains the agent. Under a sayer it says so before and after, beside the drain,
// which no failure to say it holds back, and once drained stays until ctx or running ends.
func (h *Host) drainAndStay(ctx, running context.Context, sayer drainSayer, machine *runs.Machine) {
	if sayer == nil {
		h.drain(ctx, running, machine)
		return
	}
	machine.Drain()             // no new run from here on, however long the mark takes
	marks := make(chan bool, 2) // one goroutine says both, so "drains" never follows "drained"
	said := make(chan struct{})
	go func() {
		defer close(said)
		for drained := range marks {
			h.sayProtected(ctx, running, sayer, drained)
		}
	}()
	defer func() {
		close(marks)
		<-said
	}()
	marks <- false
	h.drain(ctx, running, machine)
	if !h.drained.Load() {
		return
	}
	marks <- true
	select {
	case <-ctx.Done():
	case <-running.Done():
	}
}

// sayProtected is say, its panic reported: a mark that cannot be written never ends the agent,
// whose drain goes on (CON-001).
func (h *Host) sayProtected(ctx, running context.Context, sayer drainSayer, drained bool) {
	err := protected(ctx, func(context.Context) error {
		h.say(ctx, running, sayer, drained)
		return nil
	})
	if err != nil {
		h.failing("agent.drain_mark_panicked")(err)
	}
}

// say tells through sayer whether the agent is drained or drains, again after each failure, until
// it is told, its pod is replaced, or ctx or running ends.
func (h *Host) say(ctx, running context.Context, sayer drainSayer, drained bool) {
	we := wideevent.Begin(h.options.Emitter, "agent.drain_mark")
	defer we.Emit()
	we.Bool("agent.drain_mark.drained", drained)
	waiting, cancel := context.WithCancel(ctx)
	defer cancel()
	defer context.AfterFunc(running, cancel)() // a bare cancel: it cannot fail
	failures, err := untilDone(waiting, func() error { return sayer.SayDrained(waiting, drained) },
		func(err error) bool { return errors.Is(err, pods.ErrReplaced) },
		h.failing("agent.drain_mark_failing"))
	we.Int("agent.drain_mark.failures", failures)
	if err != nil {
		we.Bool("degraded", true).Failure(err)
		return
	}
	we.Success()
}

// failing emits name with a failure, at once: the event of the work it is part of ends only later.
func (h *Host) failing(name string) func(error) {
	return func(err error) {
		we := wideevent.Begin(h.options.Emitter, name)
		we.Bool("degraded", true).Failure(err)
		we.Emit()
	}
}

// drainAsked reads through sayer whether a drain was asked of the agent before it was started,
// again after each failure until it knows or ctx ends: an agent that does not know takes no run.
// A missing right or a replaced pod ends it at once: waiting changes neither.
func (h *Host) drainAsked(ctx context.Context, sayer drainSayer) (asked bool, err error) {
	we := wideevent.Begin(h.options.Emitter, "agent.drain_read")
	defer we.Emit()
	failures, err := untilDone(ctx, func() error {
		asked, err = sayer.DrainAsked(ctx)
		return err
	}, func(err error) bool { return errors.Is(err, pods.ErrForbidden) || errors.Is(err, pods.ErrReplaced) },
		h.failing("agent.drain_read_failing"))
	we.Int("agent.drain_read.failures", failures).Bool("agent.drain_read.asked", asked)
	if err != nil {
		we.Failure(err)
		if ctx.Err() != nil {
			return false, ctx.Err() // the stop's end, not the last answer of the API
		}
		return false, fmt.Errorf("agent: read whether the pod is marked as draining: %w", err)
	}
	we.Success()
	return asked, nil
}

// untilDone runs try until it succeeds or fails for good (final), again after a doubling wait, or
// until ctx ends; it answers the last failure. said hears the first failure that is tried again,
// and the first of a missing right: one that follows other failures is not hidden behind them.
func untilDone(ctx context.Context, try func() error, final func(error) bool, said func(error)) (failures int, err error) {
	heard := map[bool]bool{} // by whether the right is missing
	for wait := sayRetry; ; wait = min(2*wait, sayRetryCap) {
		if err = try(); err == nil {
			return failures, nil
		}
		failures++
		if final(err) || ctx.Err() != nil {
			return failures, err
		}
		if denied := errors.Is(err, pods.ErrForbidden); denied || failures == 1 {
			if !heard[denied] {
				said(err)
				heard[denied] = true
			}
		}
		select {
		case <-time.After(wait):
		case <-ctx.Done():
			return failures, err
		}
	}
}
