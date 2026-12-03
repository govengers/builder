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

// The fact records' bounds: the days created ahead, the partitions one maintenance drops at most,
// the batches waiting for the writer, and the attempts of one batch.
const (
	factDaysAhead       = 7
	factMaximumDrops    = 7
	factQueueLength     = 64
	factAttempts        = 5
	factAttemptTimeout  = 10 * time.Second
	factFirstRetryDelay = time.Second
)

// FactService writes one fact record per finished run (design B41): after the verdict is out,
// from the change the verdict's commit caused, never before it. Observe only hands the finished
// runs to the service's own writer (Run), so a slow or failing database never holds up the
// Dispatcher that observed them (B5); the writer writes a batch in one round trip, each attempt
// bounded, a few attempts with backoff. Whatever it could not write, a full queue included, the
// catch-up writes: every finished run without a fact within the retention, paged, at the start,
// after every reconnect of the change feed and with the daily housekeeping.
type FactService struct {
	facts         *repository.FactRepository
	emitter       wideevent.Emitter
	retentionDays int
	now           func() time.Time
	queue         chan []model.Run
	catchUp       chan struct{}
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
	return &FactService{
		facts: options.FactRepository, emitter: options.Emitter, retentionDays: options.RetentionDays, now: now,
		queue: make(chan []model.Run, factQueueLength), catchUp: make(chan struct{}, 1),
	}, nil
}

// Observe hands the finished runs among runs to the writer without waiting; a full queue leaves
// them to the catch-up.
func (s *FactService) Observe(_ context.Context, runs []model.Run) {
	finished := slices.DeleteFunc(slices.Clone(runs), func(run model.Run) bool { return run.State != model.RunStateFinished })
	if len(finished) == 0 {
		return
	}
	select {
	case s.queue <- finished:
	default:
		s.requestCatchUp()
	}
}

// Resync asks the writer for a catch-up: the change feed reconnected and may have missed verdicts.
func (s *FactService) Resync(context.Context) {
	s.requestCatchUp()
}

// Run writes the queued facts and the catch-ups, a catch-up first, until ctx ends.
func (s *FactService) Run(ctx context.Context) error {
	s.requestCatchUp()
	for {
		select {
		case <-ctx.Done():
			return nil
		case runs := <-s.queue:
			s.write(ctx, runs)
		case <-s.catchUp:
			s.CatchUp(ctx)
		}
	}
}

func (s *FactService) requestCatchUp() {
	select {
	case s.catchUp <- struct{}{}:
	default:
	}
}

// write writes the facts of a batch, a unit of work of its own; what fails every attempt is left
// to a catch-up.
func (s *FactService) write(ctx context.Context, runs []model.Run) {
	we := wideevent.Begin(s.emitter, "facts.record")
	defer we.Emit()
	recorded, attempts, err := s.record(wideevent.NewContext(ctx, we), runs)
	we.Int("facts.attempts", attempts)
	if err != nil {
		we.Failure(err)
		s.requestCatchUp()
		return
	}
	we.Int("facts.recorded", recorded).Success()
}

// record writes runs' facts, each attempt bounded, retrying with backoff until ctx ends.
func (s *FactService) record(ctx context.Context, runs []model.Run) (recorded, attempts int, err error) {
	delay := factFirstRetryDelay
	for attempts = 1; ; attempts++ {
		attempt, cancel := context.WithTimeout(ctx, factAttemptTimeout)
		recorded, err = s.facts.Record(attempt, runs)
		cancel()
		if err == nil || attempts == factAttempts {
			return recorded, attempts, err
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, attempts, errors.Join(err, ctx.Err())
		case <-timer.C:
		}
		delay *= 2
	}
}

// CatchUp writes the facts of every run that finished within the retention without one, a page
// at a time, oldest first, a unit of work of its own.
func (s *FactService) CatchUp(ctx context.Context) {
	we := wideevent.Begin(s.emitter, "facts.catch_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	since := s.now().AddDate(0, 0, -s.retentionDays)
	total, after := 0, model.Run{}
	for {
		missing, err := s.facts.Missing(ctx, since, after)
		if err != nil {
			we.Failure(err)
			return
		}
		if len(missing) == 0 {
			break
		}
		recorded, _, err := s.record(ctx, missing)
		if err != nil {
			we.Failure(err)
			return
		}
		total, after = total+recorded, missing[len(missing)-1]
	}
	we.Int("facts.recorded", total).Success()
}

// Housekeep keeps the fact partitions (Maintain) and writes the facts still missing (CatchUp):
// the daily housekeeping job's work (the interim exception to B1 in the design).
func (s *FactService) Housekeep(ctx context.Context) error {
	if _, err := s.Maintain(ctx); err != nil {
		return err
	}
	s.CatchUp(ctx)
	return nil
}

// Maintain creates the fact partitions of the next days and drops those past the retention, a
// few days a run at most; false when another maintenance was running and this one did nothing.
func (s *FactService) Maintain(ctx context.Context) (bool, error) {
	return s.facts.Maintain(ctx, factDaysAhead, s.retentionDays, factMaximumDrops)
}
