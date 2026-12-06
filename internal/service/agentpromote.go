package service

import (
	"context"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
)

// CacheWriters say whether a key's green runs write the overlay caches' next generation now (B94):
// false for a revoked or unknown key.
type CacheWriters interface {
	CacheWriter(ctx context.Context, key uuid.UUID) (bool, error)
}

// promotes says whether the `settled` of agent's assignment of fence lets it promote the run's upper
// layers (B94, B95): the record shows the run executed on that agent under that fence (an agent that
// never ran it, or ran another fence, promotes nothing) and finished green, and its requesting key
// holds cacheWriter now. It is decided from the record at every `settled`,
// so a repeated one answers the same unless an admin changed the key meanwhile, which then applies
// (a revoked writer at once). A key that cannot be read promotes nothing.
func (d *AgentDispatch) promotes(ctx context.Context, run model.Run, agent uuid.UUID, fence int64) bool {
	if d.cacheWriters == nil || run.State != model.RunStateFinished || run.Verdict != model.VerdictGreen || run.AnsweredFrom != nil ||
		run.Fence() != fence || run.AgentID == nil || *run.AgentID != agent || run.Assignment == nil || run.Assignment.Agent != agent ||
		run.RequestedBy == uuid.Nil || ctx == nil {
		return false
	}
	reading, cancel := context.WithTimeout(ctx, d.attemptTimeout)
	defer cancel()
	writer, err := d.cacheWriters.CacheWriter(reading, run.RequestedBy)
	if err != nil {
		we := wideevent.Begin(d.emitter, "run.promote")
		we.UUID("run.id", run.ID).Bool("degraded", true).Failure(err) // no promotion: the upper goes
		we.Emit()
		return false
	}
	return writer
}
