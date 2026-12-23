package agent

import (
	"context"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/agent/hostshare"
)

// Unpinner ends runs' reads of their objects, at once, and removes in the background what no run
// reads then: no run waits for a removal, neither its launch nor its slot (B92, B146).
type Unpinner struct {
	objects  hostshare.Objects
	emitter  wideevent.Emitter
	released chan struct{}
}

// NewUnpinner unpins of objects; emitter, optional, says each removal that failed.
func NewUnpinner(objects hostshare.Objects, emitter wideevent.Emitter) *Unpinner {
	return &Unpinner{objects: objects, emitter: emitter, released: make(chan struct{}, 1)}
}

// Unpin ends the pin's read and asks for the removal of what it leaves unread.
func (u *Unpinner) Unpin(project uuid.UUID, pin string) {
	u.objects.Unpin(project, pin)
	select {
	case u.released <- struct{}{}:
	default:
	}
}

// Run removes what releases left unread until ctx, the agent's shutdown, ends.
func (u *Unpinner) Run(ctx context.Context) error {
	for {
		select {
		case <-u.released:
		case <-ctx.Done():
			return ctx.Err()
		}
		if err := u.objects.RemoveUnread(ctx); err != nil && u.emitter != nil {
			we := wideevent.Begin(u.emitter, "agent.unpin")
			we.Bool("degraded", true).Failure(err)
			we.Emit()
		}
	}
}
