package server

import (
	"context"
	"sync/atomic"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	"github.com/govengers/livewire/prometheusadapter"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/controller"
	"github.com/govengers/builder/internal/database"
	"github.com/govengers/builder/pkg/api"
)

// unitEventKey carries the unitEvent NewUnitStarter began for a unit of work.
type unitEventKey struct{}

// unitEvent is the wide event of a unit of work and whether an outcome was recorded on it.
type unitEvent struct {
	we       *wideevent.Event
	observed atomic.Bool
}

// NewUnitStarter is the registry's StartUnit: a unit of work the engine runs on its own (a
// socket frame, a re-run, the feed) gets an event of its own before its work runs, so its
// queries count on it, and the event is emitted when the unit finishes. A unit that ended
// without an outcome states success with livewire.unanswered (LOG-011). A unit inside a request
// stays on the request's event.
func NewUnitStarter(emitter wideevent.Emitter, fence func(ctx context.Context) (context.Context, context.CancelFunc)) livewire.UnitStarter {
	return func(ctx context.Context, unit livewire.Unit) (context.Context, func()) {
		if wideevent.FromContext(ctx) != nil {
			return ctx, nil
		}
		release := func() {}
		if fence != nil {
			ctx, release = fence(ctx) // a pause ends the unit's database work (B81); the socket stays
		}
		event := &unitEvent{we: wideevent.Begin(emitter, "livewire."+string(unit.Kind))}
		event.we.String("livewire.kind", string(unit.Kind)).
			String("livewire.operation", string(unit.Operation)).
			String("livewire.target", unit.Target).
			String("livewire.subscription", unit.Subscription)
		ctx, queries := database.CountQueries(wideevent.NewContext(ctx, event.we))
		return context.WithValue(ctx, unitEventKey{}, event), func() {
			defer release()
			queries.Record(event.we)
			if !event.observed.Load() {
				event.we.Bool("livewire.unanswered", true).Success()
			}
			event.we.Emit()
		}
	}
}

// NewObserver is the registry's Observer: every outcome feeds the metrics; an outcome of a unit
// NewUnitStarter began is recorded on the unit's event. A REST outcome is on the request's
// event already, which the REST adapter recorded. keyRevoked, when given, learns of every
// committed revokeKey on REST and the socket (design B1: the revocation is pushed, not polled).
func NewObserver(metrics *prometheusadapter.Metrics, keyRevoked func(id uuid.UUID)) livewire.Observer {
	return func(ctx context.Context, outcome livewire.Outcome) {
		metrics.Observe(ctx, outcome)
		if keyRevoked != nil && outcome.Kind == livewire.OutcomeAfterCommit && outcome.Target == controller.MutationRevokeKey {
			if parameters, ok := outcome.Parameters.(*api.KeyParameters); ok {
				keyRevoked(parameters.ID)
			}
		}
		event, ok := ctx.Value(unitEventKey{}).(*unitEvent)
		if !ok || outcome.Kind == livewire.OutcomeAfterCommit {
			return
		}
		event.observed.Store(true)
		we := event.we
		we.String("livewire.kind", string(outcome.Kind)).
			String("livewire.operation", string(outcome.Operation)).
			String("livewire.target", outcome.Target).
			String("livewire.subscription", outcome.Subscription).
			Int("livewire.status", outcome.Status).
			Duration("livewire.duration", outcome.Duration).
			Duration("livewire.query_wait", outcome.QueryWait)
		if outcome.Identity != nil {
			we.UserID(outcome.Identity.UserID)
		}
		recordIdentifiers(we, outcome.Parameters)
		if outcome.Err != nil {
			we.Failure(outcome.Err)
		} else if !we.HasError() {
			we.Success()
		}
	}
}

// recordIdentifiers puts the business identifiers of a socket unit's decoded parameters on its
// event (LOG-003): the services record them on a REST request's event.
func recordIdentifiers(we *wideevent.Event, parameters any) {
	switch typed := parameters.(type) {
	case *api.RunParameters:
		we.UUID("run.id", typed.ID)
	case *api.ProjectParameters:
		we.String("project.name", typed.Name)
	case *api.KeyParameters:
		we.UUID("key.id", typed.ID)
	default:
	}
}
