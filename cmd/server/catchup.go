package main

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/server"
	"github.com/govengers/builder/internal/service"
)

// catchingUp is the catch-up of a server with standbys (B166) and what it is wired to that is
// made after it: the intake and the dispatcher ask it, and it asks them.
type catchingUp struct {
	*service.CatchUp
	intake     *service.IntakeService
	dispatcher *service.Dispatcher
	dispatch   *service.AgentDispatch // nil with EXECUTION=server
	// compare and whole are the replication's: the record against this disk, and whether nothing
	// of what the record names is left to ask for (B166). Nil without one.
	compare func(ctx context.Context)
	whole   func() bool
	// removeOwnLogs is service.RemoveOwnLogs, and raised says that it ran in this process.
	removeOwnLogs func(ctx context.Context) error
	raised        bool
}

// atTheRaise removes what this disk has of the logs this server writes itself (B163), once: a
// server that resumes after a pause leads under the same epoch, and its logs are the current ones.
// Nil without standbys, where a server's logs are its own from one start to the next.
func (c *catchingUp) atTheRaise(ctx context.Context) error {
	if c == nil || c.raised {
		return nil
	}
	if err := c.removeOwnLogs(ctx); err != nil {
		return fmt.Errorf("remove the logs written anew: %w", err)
	}
	c.raised = true
	return nil
}

// newCatchUp is nil without standbys.
func newCatchUp(options *applicationOptions, businessServices *services, reached *clients) (*catchingUp, error) {
	if !options.Standbys {
		return nil, nil //nolint:nilnil // no standbys, nothing to catch up with
	}
	created := &catchingUp{}
	var err error
	created.CatchUp, err = service.NewCatchUp(&service.CatchUpOptions{
		Record: businessServices.runRecords, Remote: reached.remote, RunService: businessServices.runs,
		// the other replicas first: they have everything, the origin what it was pushed
		Sources: append(slices.Clone(options.CatchUpSources), businessServices.origins.Fetched),
		Admit:   func(run uuid.UUID) (func(), bool) { return created.intake.TryAdmit(run) },
		Woken:   func(runs []uuid.UUID) { created.dispatcher.Woken(runs) },
		Wake: func() {
			if created.dispatch != nil {
				created.dispatch.Reconsider()
			}
		},
		Registerer: options.Metrics, Namespace: server.Namespace,
	})
	if err != nil {
		return nil, fmt.Errorf("catch-up: %w", err)
	}
	return created, nil
}

// gate is nil, the open one, without standbys.
func (c *catchingUp) gate() service.ProjectGate {
	if c == nil {
		return nil
	}
	return c.CatchUp
}

// assignable is nil without standbys.
func (c *catchingUp) assignable() func(run, split uuid.UUID) bool {
	if c == nil {
		return nil
	}
	return c.Assignable
}

// lead is one leading period's catch-up, after the dispatcher was resumed
// (leadership.WhileLeading): everything closes again as the period ends, unless the server
// stops: a leader that stops goes on telling its standbys that it lacks nothing.
func (c *catchingUp) lead(stopping context.Context, emitter wideevent.Emitter) func(ctx context.Context) error {
	return func(ctx context.Context) error {
		defer func() {
			if stopping.Err() == nil {
				c.Forget()
			}
		}()
		var comparing sync.WaitGroup
		defer comparing.Wait()
		if c.compare != nil { // beside the catch-up, never before it
			comparing.Go(func() { c.compare(ctx) })
		}
		c.Run(ctx, func(err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			we := wideevent.Begin(emitter, "catchup.try")
			we.Failure(err)
			we.Emit()
		})
		<-ctx.Done()
		return nil
	}
}

// bind gives the catch-up what it asks, once that is made; nothing to do without standbys.
func (c *catchingUp) bind(intake *service.IntakeService, dispatcher *service.Dispatcher) {
	if c != nil {
		c.intake, c.dispatcher = intake, dispatcher
	}
}

// complete says whether a file the record names and this server lacks is lost to it, and not still
// on its way; nil, always so, without standbys.
func (c *catchingUp) complete() func() bool {
	if c == nil {
		return nil
	}
	return func() bool { return c.whole == nil || c.whole() }
}
