package service

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/google/uuid"
	wideevent "github.com/govengers/wide-event-logger"
	"github.com/prometheus/client_golang/prometheus"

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
	factDaysAhead    = 7
	factMaximumDrops = 7
	// factMaintenanceBatch is the most rows one maintenance step moves or deletes, a few seconds of work.
	factMaintenanceBatch = 10_000
	factQueueLength      = 64
	factAttempts         = 5
	factAttemptTimeout   = 10 * time.Second
	factFirstRetryDelay  = time.Second
	// A catch-up that failed is due again after a backoff, doubling up to the cap.
	catchUpFirstRetry = 10 * time.Second
	catchUpRetryCap   = 10 * time.Minute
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
	// maintenanceBatch is the most rows a maintenance step moves or deletes.
	maintenanceBatch int
	now              func() time.Time
	queue            chan []model.Run
	catchUp          chan struct{}
	// rollups keeps the Insights rollups after each batch (B118), nil without them, in the days
	// of timeZone, which also bound the retention.
	rollups   *repository.RollupRepository
	timeZone  *time.Location
	rollupLag rollupLag
	// units, nil without, reads the decided unit attempts written with a run's fact (B129).
	units UnitFacts
}

// FactServiceOptions are the dependencies of a FactService. FactRepository and Emitter are
// required; RetentionDays is how long the facts are kept, positive; Now replaces the clock in
// tests.
type FactServiceOptions struct {
	FactRepository *repository.FactRepository
	Emitter        wideevent.Emitter
	RetentionDays  int
	Now            func() time.Time
	// MaintenanceBatch is the most rows a step of the maintenance moves or deletes; 0 is 10 000.
	MaintenanceBatch int
	// RollupRepository, when set, keeps the Insights rollups (B118) in the days of TimeZone,
	// which it then requires. TimeZone's days also bound the retention; UTC when nil.
	RollupRepository *repository.RollupRepository
	TimeZone         *time.Location
	// Registerer, when set, takes the gauge <Namespace>_rollup_stuck_day_seconds (B118).
	Registerer prometheus.Registerer
	Namespace  string
	// UnitFacts, when set, gives the decided unit attempts of finished runs, written with their
	// run's fact (B129).
	UnitFacts UnitFacts
}

// NewFactService fails without a dependency or a positive retention.
func NewFactService(options *FactServiceOptions) (*FactService, error) {
	if options == nil || options.FactRepository == nil || options.Emitter == nil || options.RetentionDays < 1 {
		return nil, errors.New("fact service: FactRepository, Emitter and a positive RetentionDays are required")
	}
	if options.RollupRepository != nil && options.TimeZone == nil {
		return nil, errors.New("fact service: a RollupRepository needs the TimeZone of its days")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	created := &FactService{
		facts: options.FactRepository, emitter: options.Emitter, retentionDays: options.RetentionDays, now: now,
		maintenanceBatch: cmp.Or(options.MaintenanceBatch, factMaintenanceBatch),
		queue:            make(chan []model.Run, factQueueLength), catchUp: make(chan struct{}, 1),
		rollups: options.RollupRepository, timeZone: cmp.Or(options.TimeZone, time.UTC), units: options.UnitFacts,
	}
	if options.Registerer != nil {
		stuck := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: options.Namespace, Subsystem: "rollup", Name: "stuck_day_seconds",
			Help: "Seconds since the first Insights rollup pass that stopped before today, while none since reached today; 0 when the last pass reached today.",
		}, func() float64 { return created.rollupLag.seconds(created.now()) })
		if err := options.Registerer.Register(stuck); err != nil {
			return nil, fmt.Errorf("fact service: register metrics: %w", err)
		}
	}
	return created, nil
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

// Run writes the queued facts and the catch-ups, a catch-up first, until ctx ends. A catch-up
// that failed stays due: it runs again after a backoff (a deadline, not a poll), or sooner when
// asked.
func (s *FactService) Run(ctx context.Context) error {
	s.requestCatchUp()
	retry := time.NewTimer(time.Hour)
	retry.Stop()
	backoff := catchUpFirstRetry
	for {
		select {
		case <-ctx.Done():
			retry.Stop()
			return nil
		case runs := <-s.queue:
			if s.write(ctx, runs) {
				s.rollUp(ctx) // the batch marked its days with its facts (B118)
			}
		case <-retry.C:
			s.requestCatchUp()
		case <-s.catchUp:
			err := s.CatchUp(ctx)
			// what was written marked its days, also after a catch-up that failed part of the way,
			// and a housekeeping's catch-up and the attach of a staged day marked theirs; at the
			// start this is the backfill (the days after the last final one)
			s.rollUp(ctx)
			if err != nil && ctx.Err() == nil {
				retry.Reset(backoff)
				backoff = min(2*backoff, catchUpRetryCap)
				continue
			}
			backoff = catchUpFirstRetry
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
// to a catch-up. It answers whether the batch was written.
func (s *FactService) write(ctx context.Context, runs []model.Run) bool {
	we := wideevent.Begin(s.emitter, "facts.record")
	defer we.Emit()
	recorded, attempts, err := s.record(wideevent.NewContext(ctx, we), runs)
	we.Int("facts.attempts", attempts)
	if err != nil {
		we.Failure(err)
		s.requestCatchUp()
		return false
	}
	we.Int("facts.recorded", recorded).Success()
	return true
}

// record writes runs' facts, each attempt bounded, retrying with backoff until ctx ends.
func (s *FactService) record(ctx context.Context, runs []model.Run) (recorded, attempts int, err error) {
	delay := factFirstRetryDelay
	for attempts = 1; ; attempts++ {
		attempt, cancel := context.WithTimeout(ctx, factAttemptTimeout)
		recorded, err = s.recordWithUnits(attempt, runs)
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
// at a time, oldest first, a unit of work of its own. Each page's read is bounded. A batch that
// fails is written run by run: a run whose fact fails is skipped, so it cannot strand the pages
// after it, and stays missing for the next catch-up; the answer is then the failure.
func (s *FactService) CatchUp(ctx context.Context) error {
	we := wideevent.Begin(s.emitter, "facts.catch_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	since := s.retained(s.now()).FirstStart
	total, skipped, after := 0, 0, model.Run{}
	var failure error
	for {
		missing, err := s.missingPage(ctx, since, after)
		if err != nil {
			we.Int("facts.recorded", total).Failure(err)
			return err
		}
		if len(missing) == 0 {
			break
		}
		recorded, failed, err := s.recordPage(ctx, missing)
		total, skipped, after = total+recorded, skipped+failed, missing[len(missing)-1]
		failure = cmp.Or(failure, err)
	}
	we.Int("facts.recorded", total).Int("facts.skipped", skipped)
	if failure != nil {
		we.Failure(fmt.Errorf("%d runs without a fact, kept for the next catch-up: %w", skipped, failure))
		return failure
	}
	we.Success()
	return nil
}

// missingPage reads one page of the runs without a fact, bounded.
func (s *FactService) missingPage(ctx context.Context, since time.Time, after model.Run) ([]model.Run, error) {
	bounded, cancel := context.WithTimeout(ctx, factAttemptTimeout)
	defer cancel()
	return s.facts.Missing(bounded, since, after)
}

// recordPage writes a page's facts in one bounded attempt, run by run when it fails (a catch-up
// that failed is due again, so it needs no retries of its own); it answers how many it wrote,
// how many it skipped and the first failure.
func (s *FactService) recordPage(ctx context.Context, runs []model.Run) (recorded, skipped int, err error) {
	if written, err := s.recordOnce(ctx, runs); err == nil {
		return written, 0, nil
	}
	var failure error
	for _, run := range runs {
		written, err := s.recordOnce(ctx, []model.Run{run})
		if err != nil {
			skipped++
			failure = cmp.Or(failure, err)
			continue
		}
		recorded += written
	}
	return recorded, skipped, failure
}

func (s *FactService) recordOnce(ctx context.Context, runs []model.Run) (int, error) {
	bounded, cancel := context.WithTimeout(ctx, factAttemptTimeout)
	defer cancel()
	return s.recordWithUnits(bounded, runs)
}

// UnitFacts are the decided unit attempts of finished runs, for their facts (B129): the run's
// units as the units run recorded them (run_units), by run; none for a run without units.
type UnitFacts interface {
	UnitFacts(ctx context.Context, runs []uuid.UUID) (map[uuid.UUID][]model.UnitAttemptFact, error)
}

// recordWithUnits writes runs' facts with their units' facts, read first: a run fact is never
// written without them (a failed read fails the write, and the catch-up writes them later).
func (s *FactService) recordWithUnits(ctx context.Context, runs []model.Run) (int, error) {
	var units map[uuid.UUID][]model.UnitAttemptFact
	if s.units != nil {
		ids := make([]uuid.UUID, 0, len(runs))
		for _, run := range runs {
			ids = append(ids, run.ID)
		}
		var err error
		if units, err = s.units.UnitFacts(ctx, ids); err != nil {
			return 0, fmt.Errorf("read the units of %d runs: %w", len(runs), err)
		}
	}
	return s.facts.Record(ctx, runs, units)
}

// Housekeep keeps the fact partitions (Maintain), writes the facts still missing (CatchUp) and
// deletes the rollups past the retention (B118): the daily housekeeping job's work (the interim
// exception to B1 in the design). It also asks the loop (Run) for a catch-up, whose rollup pass
// computes the days without runs since the last final one: a loop abandoned on a quiet day counts.
func (s *FactService) Housekeep(ctx context.Context) error {
	_, maintainError := s.Maintain(ctx)
	err := errors.Join(maintainError, s.CatchUp(ctx), s.expireRollups(ctx))
	s.requestCatchUp()
	return err
}

// Maintain creates the partitions of every fact table (run_facts and B129's) for the next days and
// drops those past the one retention (D3), a few days a run at most; false when another maintenance
// was running on run_facts and this one did nothing. A table that fails keeps the others going.
func (s *FactService) Maintain(ctx context.Context) (bool, error) {
	policy := repository.MaintenancePolicy{
		DaysAhead: factDaysAhead, FirstDay: s.retained(s.now()).FirstPartition, MaximumDrops: factMaximumDrops, BatchSize: s.maintenanceBatch,
	}
	var maintained bool
	var failures []error
	for _, table := range repository.FactTables {
		done, err := s.facts.Maintain(ctx, table, policy)
		if table == repository.RunFacts {
			maintained = done
		}
		failures = append(failures, err)
	}
	return maintained, errors.Join(failures...)
}

// retained is what the retention keeps at now (B118): the facts' and the rollups' one cutoff, in
// the days of the time zone.
func (s *FactService) retained(now time.Time) model.Retained {
	return model.RetainedAt(now, s.timeZone, s.retentionDays)
}
