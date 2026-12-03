package service

import (
	"context"
	"errors"
	"slices"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// RunObserver learns of the runs the Dispatcher read after each batch of changes of the record,
// and of every resync, when changes may have been missed (FiguresService, FactService).
type RunObserver interface {
	Observe(ctx context.Context, runs []model.Run)
	Resync(ctx context.Context)
}

// The fact records' bounds: the days created ahead, and how far back a resync looks for a
// verdict whose fact a stopped server did not write.
const (
	factDaysAhead     = 7
	factCatchUpWindow = 48 * time.Hour
)

// FactService writes one fact record per finished run (design B41): after the verdict is out,
// from the change the verdict's commit caused, never before it, and for a whole batch of changes
// in one round trip (B5). A fact a stopped server missed is written by the next resync.
type FactService struct {
	facts         *repository.FactRepository
	emitter       wideevent.Emitter
	retentionDays int
	now           func() time.Time
}

// FactServiceOptions are the dependencies of a FactService. FactRepository and Emitter are
// required; RetentionDays is how long the facts are kept, positive; Now replaces the clock in
// tests.
type FactServiceOptions struct {
	FactRepository *repository.FactRepository
	Emitter        wideevent.Emitter
	RetentionDays  int
	Now            func() time.Time
}

// NewFactService fails without a dependency or a positive retention.
func NewFactService(options *FactServiceOptions) (*FactService, error) {
	if options == nil || options.FactRepository == nil || options.Emitter == nil || options.RetentionDays < 1 {
		return nil, errors.New("fact service: FactRepository, Emitter and a positive RetentionDays are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &FactService{facts: options.FactRepository, emitter: options.Emitter, retentionDays: options.RetentionDays, now: now}, nil
}

// Observe writes the facts of the finished runs among runs, a unit of work of its own.
func (s *FactService) Observe(ctx context.Context, runs []model.Run) {
	if !slices.ContainsFunc(runs, func(run model.Run) bool { return run.State == model.RunStateFinished }) {
		return
	}
	we := wideevent.Begin(s.emitter, "facts.record")
	defer we.Emit()
	recorded, err := s.facts.Record(wideevent.NewContext(ctx, we), runs)
	if err != nil {
		we.Failure(err)
		return
	}
	we.Int("facts.recorded", recorded).Success()
}

// Resync writes the facts of the runs that finished in the last two days without one, a page at
// a time, a unit of work of its own.
func (s *FactService) Resync(ctx context.Context) {
	we := wideevent.Begin(s.emitter, "facts.catch_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	since, total := s.now().Add(-factCatchUpWindow), 0
	for {
		missing, err := s.facts.Missing(ctx, since)
		if err != nil {
			we.Failure(err)
			return
		}
		recorded, err := s.facts.Record(ctx, missing)
		if err != nil {
			we.Failure(err)
			return
		}
		total += recorded
		if recorded == 0 {
			break // nothing was missing, or nothing more can be written
		}
	}
	we.Int("facts.recorded", total).Success()
}

// Maintain creates the fact partitions of the next days and drops those past the retention: the
// housekeeping schedule's work (the interim exception to B1 in the design).
func (s *FactService) Maintain(ctx context.Context) error {
	return s.facts.Maintain(ctx, factDaysAhead, s.retentionDays)
}
