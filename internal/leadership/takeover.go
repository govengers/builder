package leadership

import (
	"context"
	"time"

	wideevent "github.com/govengers/wide-event-logger"
)

// The steps of a takeover, the closed label set of the takeover's gauge (B160): from the lock to
// leading. wire is what the server builds between the leadership and its establishment.
const (
	stepMigrate   = "migrate"
	stepRaise     = "raise"
	stepDrain     = "drain"
	stepConfirm   = "confirm"
	stepWire      = "wire"
	stepEstablish = "establish"
	stepTotal     = "total"
)

// takeover times the steps of a server's takeover, on its gauge and on the event of ctx. A nil
// takeover times nothing.
type takeover struct {
	metrics       *Metrics
	started, last time.Time
}

func newTakeover(metrics *Metrics, locked time.Time) *takeover {
	return &takeover{metrics: metrics, started: locked, last: locked}
}

// done ends step, which began where the one before it ended.
func (t *takeover) done(ctx context.Context, step string) {
	if t == nil {
		return
	}
	now := time.Now()
	t.record(ctx, step, now.Sub(t.last))
	t.last = now
}

// total records the time from the lock to now.
func (t *takeover) total(ctx context.Context) {
	if t != nil {
		t.record(ctx, stepTotal, time.Since(t.started))
	}
}

func (t *takeover) record(ctx context.Context, step string, took time.Duration) {
	t.metrics.takeover.WithLabelValues(step).Set(took.Seconds())
	wideevent.FromContext(ctx).Int64("leadership.takeover."+step+"_ms", took.Milliseconds())
}
