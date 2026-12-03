package service

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/govengers/livewire"
	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// FiguresTable is the name the live figures change under in the engine's change feed: no table
// of the record, a name the FiguresService's own changes carry (Feed).
const FiguresTable = "run_figures"

// The figures' windows and the bounds of a failed rebuild's retries.
const (
	queueWaitWindow       = time.Hour
	rebuildFirstRetry     = time.Second
	rebuildMaximumBackoff = time.Minute
)

// FiguresService keeps the figures of the Live page (B43) in memory: incremental aggregates per
// project and of all projects, maintained from the run transitions the Dispatcher reads after
// each change of the record. A batch costs work in proportion to its runs, a snapshot a constant
// (the exact percentiles are read from sorted samples); nothing per batch or per snapshot walks
// every run the figures hold. Every batch is applied under one lock and announced once, so a
// snapshot never counts a run in two states. "Today" is the day in the configured time zone.
//
// The figures are rebuilt from the record (one consistent snapshot, paged) at the start and after
// every reconnect of the change feed, on the service's own goroutine (Run), never on the
// Dispatcher's; until a rebuild succeeds they say so (Rebuilding) and it is retried with backoff.
//
// Capacity: one entry per open run and per run that ended today or yesterday (about 200 bytes),
// one sample per run finished today and per queue wait of the last hour; the figures of a day of
// 100 000 runs take about 30 MB. Keeping a sample sorted moves the samples after it, a memmove
// of 8 bytes each, which stays well below a millisecond up to a million samples a day.
//
// Each replica keeps its own aggregate from the shared record, which keeps the counts right; the
// slots are the replica's own and move to the agents' registry with several replicas (B50).
type FiguresService struct {
	runs    *repository.RunRepository
	slots   func() (inUse, total int)
	zone    *time.Location
	now     func() time.Time
	emitter wideevent.Emitter

	mutex         sync.Mutex
	day           time.Time // the start of today
	entries       map[uuid.UUID]figureRun
	scopes        map[string]*aggregate // by project; "" is every project
	expiries      waitExpiries          // the counted queue waits by when they leave the window
	rebuilding    bool
	rebuildDue    bool
	rebuildRetry  time.Time     // when a failed rebuild is tried again; zero while none failed
	backoff       time.Duration // the wait after the next failure
	duringRebuild []model.Run   // what was observed while a rebuild read the record

	changed chan struct{} // an announcement for the engine's feed (Feed)
	wake    chan struct{} // Run recomputes its deadline or rebuilds
}

// figureRun is what the figures need of one run, and whether its queue wait is counted.
type figureRun struct {
	project     string
	state       model.RunState
	verdict     model.Verdict
	requestedAt time.Time
	endedAt     *time.Time
	queuedAt    *time.Time
	slotGranted *time.Time
	waitCounted bool
}

// aggregate are the figures of one scope.
type aggregate struct {
	waiting, queued, running int
	verdicts                 map[model.Verdict]int
	toVerdict                sortedDurations // of today's finished runs
	waits                    sortedDurations // of the queue waits of the last hour
}

// FiguresServiceOptions are the dependencies of a FiguresService. RunRepository, Slots, TimeZone
// and Emitter are required; Now replaces the clock in tests.
type FiguresServiceOptions struct {
	RunRepository *repository.RunRepository
	Slots         func() (inUse, total int)
	TimeZone      *time.Location
	Emitter       wideevent.Emitter
	Now           func() time.Time
}

// NewFiguresService fails without a dependency.
func NewFiguresService(options *FiguresServiceOptions) (*FiguresService, error) {
	if options == nil || options.RunRepository == nil || options.Slots == nil || options.TimeZone == nil || options.Emitter == nil {
		return nil, errors.New("figures service: RunRepository, Slots, TimeZone and Emitter are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	service := &FiguresService{
		runs: options.RunRepository, slots: options.Slots, zone: options.TimeZone, now: now, emitter: options.Emitter,
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1), backoff: rebuildFirstRetry,
	}
	service.reset(startOfDay(now(), options.TimeZone))
	return service, nil
}

// Observe applies the runs the Dispatcher read after a batch of changes and announces the new
// figures once. A run read older than what the figures hold (a state it already left) is
// ignored: a state never goes back (B62).
func (s *FiguresService) Observe(_ context.Context, runs []model.Run) {
	if len(runs) == 0 {
		return
	}
	s.mutex.Lock()
	s.apply(runs)
	if s.rebuilding {
		s.duringRebuild = append(s.duringRebuild, runs...)
	}
	s.mutex.Unlock()
	s.announce()
	s.signal()
}

// Resync asks Run for a rebuild from the record: at the start, and whenever the change feed
// reconnected and may have missed changes. It returns at once; the figures say they are
// rebuilding until the rebuild succeeded.
func (s *FiguresService) Resync(context.Context) {
	s.mutex.Lock()
	s.rebuilding, s.rebuildDue = true, true
	s.mutex.Unlock()
	s.announce()
	s.signal()
}

// SlotsChanged announces the figures when the slots in use changed (the Scheduler's Changed).
func (s *FiguresService) SlotsChanged() { s.announce() }

// Run rebuilds the figures when asked and moves them along while no run changes: at midnight a
// new day starts, and a queue wait leaves the last hour. Each is a deadline, never a poll (B1);
// a boundary that is due is handled before the next deadline is set. It returns when ctx ends.
func (s *FiguresService) Run(ctx context.Context) error {
	for {
		s.expire()
		if s.rebuildIsDue() {
			s.rebuild(ctx)
		}
		timer := time.NewTimer(max(s.nextDeadline().Sub(s.now()), 0))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-s.wake:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// Snapshot answers the figures of a project, or of every project for an empty project.
func (s *FiguresService) Snapshot(project string) model.RunFigures {
	now := s.now()
	figures := model.RunFigures{Day: now.In(s.zone).Format(time.DateOnly), TimeZone: s.zone.String()}
	s.mutex.Lock()
	figures.Rebuilding = s.rebuilding
	if scope, found := s.scopes[project]; found {
		figures.Waiting, figures.Queued, figures.Running = scope.waiting, scope.queued, scope.running
		figures.Green, figures.Red, figures.Errored = scope.verdicts[model.VerdictGreen], scope.verdicts[model.VerdictRed], scope.verdicts[model.VerdictErrored]
		figures.TimeToVerdictMedian = scope.toVerdict.percentile(0.5)
		figures.TimeToVerdictPercentile90 = scope.toVerdict.percentile(0.9)
		figures.QueueWaitMedian = scope.waits.percentile(0.5)
	}
	s.mutex.Unlock()
	figures.SlotsInUse, figures.SlotsTotal = s.slots()
	return figures
}

// Feed is the engine's change feed: the record's changes from inner, and a change of
// FiguresTable whenever the figures changed, so a live read of them is re-run after the figures
// applied a change, never before. Every callback runs on the goroutine that called Run, the
// feed's, as livewire.ChangeFeed asks.
func (s *FiguresService) Feed(inner livewire.ChangeFeed) livewire.ChangeFeed {
	return figuresFeed{inner: inner, figures: s}
}

type figuresFeed struct {
	inner   livewire.ChangeFeed
	figures *FiguresService
}

func (f figuresFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	feeding, cancel := context.WithCancel(ctx)
	defer cancel()
	callbacks := make(chan func())
	forward := func(callback func()) {
		select {
		case callbacks <- callback:
		case <-feeding.Done():
		}
	}
	ended := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil { // CON-001
				ended <- fmt.Errorf("the change feed panicked: %v", recovered)
			}
		}()
		ended <- f.inner.Run(feeding,
			func(change livewire.Change) { forward(func() { onChange(change) }) },
			func() { forward(onResync) })
	}()
	for {
		select {
		case callback := <-callbacks:
			callback()
		case <-f.figures.changed:
			onChange(livewire.Change{Table: FiguresTable, Operation: livewire.ChangeUpdate})
		case err := <-ended:
			return err
		}
	}
}

// announce asks the feed for one change of FiguresTable; announcements not yet taken merge.
func (s *FiguresService) announce() {
	select {
	case s.changed <- struct{}{}:
	default:
	}
}

func (s *FiguresService) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// apply puts each run's newest state into the aggregates. Call it with the mutex held.
func (s *FiguresService) apply(runs []model.Run) {
	windowStart := s.now().Add(-queueWaitWindow)
	for _, run := range runs {
		known, found := s.entries[run.ID]
		if found && stateRank(run.State) < stateRank(known.state) {
			continue
		}
		next := toFigureRun(run)
		if found {
			s.contribute(known, -1)
			next.waitCounted = known.waitCounted
		}
		if !next.waitCounted && next.slotGranted != nil && next.queuedAt != nil && next.slotGranted.After(windowStart) {
			next.waitCounted = true
			s.addWait(next)
			heap.Push(&s.expiries, waitExpiry{run: run.ID, leaves: next.slotGranted.Add(queueWaitWindow)})
		}
		s.contribute(next, 1)
		s.entries[run.ID] = next
	}
}

// contribute adds a run's state and its verdict of today to the aggregates of its scopes, or
// takes them away (sign -1). Call it with the mutex held.
func (s *FiguresService) contribute(run figureRun, sign int) {
	finishedToday := run.state == model.RunStateFinished && run.endedAt != nil && !run.endedAt.Before(s.day)
	for _, scope := range s.scopesOf(run.project) {
		switch run.state {
		case model.RunStateWaiting:
			scope.waiting += sign
		case model.RunStateQueued:
			scope.queued += sign
		case model.RunStateRunning:
			scope.running += sign
		case model.RunStateFinished, model.RunStateCancelled:
		}
		if !finishedToday {
			continue
		}
		scope.verdicts[run.verdict] += sign
		if sign > 0 {
			scope.toVerdict.add(timeToVerdict(run))
		} else {
			scope.toVerdict.remove(timeToVerdict(run))
		}
	}
}

func (s *FiguresService) addWait(run figureRun) {
	for _, scope := range s.scopesOf(run.project) {
		scope.waits.add(queueWait(run))
	}
}

func (s *FiguresService) removeWait(run figureRun) {
	for _, scope := range s.scopesOf(run.project) {
		scope.waits.remove(queueWait(run))
	}
}

// scopesOf answers the aggregates a run of the project counts in: every project's and its own.
func (s *FiguresService) scopesOf(project string) []*aggregate {
	scopes := make([]*aggregate, 0, 2)
	for _, name := range []string{"", project} {
		scope, found := s.scopes[name]
		if !found {
			scope = &aggregate{verdicts: map[model.Verdict]int{}}
			s.scopes[name] = scope
		}
		scopes = append(scopes, scope)
	}
	return scopes
}

// expire moves the figures past every boundary that is due: the waits that left the last hour
// and the start of a new day, announced once.
func (s *FiguresService) expire() {
	now := s.now()
	s.mutex.Lock()
	changed := false
	for s.expiries.Len() > 0 && !s.expiries[0].leaves.After(now) {
		due, _ := heap.Pop(&s.expiries).(waitExpiry)
		run, found := s.entries[due.run]
		if found && run.waitCounted {
			s.removeWait(run)
			run.waitCounted = false
			s.entries[due.run] = run
			changed = true
		}
	}
	if today := startOfDay(now, s.zone); today.After(s.day) {
		s.startDay(today)
		changed = true
	}
	s.mutex.Unlock()
	if changed {
		s.announce()
	}
}

// startDay begins a new day: today's verdicts start from none, and the runs that ended before
// yesterday leave (yesterday's stay a day, so a late read of one is still known as ended). Once a
// day, so it may walk the runs. Call it with the mutex held.
func (s *FiguresService) startDay(today time.Time) {
	entries := s.entries
	s.reset(today)
	yesterday := startOfDay(today.Add(-time.Hour), s.zone)
	for id, run := range entries {
		if run.endedAt != nil && run.endedAt.Before(yesterday) && !run.waitCounted {
			continue
		}
		s.entries[id] = run
		s.contribute(run, 1)
		if run.waitCounted {
			s.addWait(run)
		}
	}
}

// reset empties the aggregates for the day. Call it with the mutex held, or before the service
// is shared.
func (s *FiguresService) reset(today time.Time) {
	s.day = today
	s.entries = map[uuid.UUID]figureRun{}
	s.scopes = map[string]*aggregate{}
}

func (s *FiguresService) rebuildIsDue() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.rebuildDue && !s.now().Before(s.rebuildRetry)
}

// rebuild reads the figures from the record, a unit of work of its own, and installs them with
// what was observed meanwhile applied again; a failure keeps the figures as they were, marked
// rebuilding, and retries after a backoff.
func (s *FiguresService) rebuild(ctx context.Context) {
	we := wideevent.Begin(s.emitter, "figures.rebuild")
	defer we.Emit()
	s.mutex.Lock()
	s.rebuildDue, s.duringRebuild = false, nil
	s.mutex.Unlock()
	now := s.now()
	today := startOfDay(now, s.zone)
	var runs []model.Run
	err := s.runs.ForFigures(wideevent.NewContext(ctx, we), startOfDay(today.Add(-time.Hour), s.zone), now.Add(-queueWaitWindow),
		func(page []model.Run) error {
			runs = append(runs, page...)
			return nil
		})
	s.mutex.Lock()
	if err != nil {
		s.rebuildDue, s.rebuildRetry = true, s.now().Add(s.backoff)
		s.backoff = min(2*s.backoff, rebuildMaximumBackoff)
		s.mutex.Unlock()
		we.Failure(err)
		return
	}
	observed := s.duringRebuild
	s.reset(today)
	s.expiries = nil
	s.apply(runs)
	s.apply(observed)
	s.rebuilding = s.rebuildDue // a resync during the rebuild asks for another
	s.duringRebuild, s.rebuildRetry, s.backoff = nil, time.Time{}, rebuildFirstRetry
	s.mutex.Unlock()
	s.announce()
	we.Int("figures.runs", len(runs)).Success()
}

// nextDeadline is the next moment the figures change without a change of the record: the next
// midnight, the first queue wait to leave the last hour, or a failed rebuild's retry.
func (s *FiguresService) nextDeadline() time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	next := nextStartOfDay(s.day, s.zone)
	if s.expiries.Len() > 0 && s.expiries[0].leaves.Before(next) {
		next = s.expiries[0].leaves
	}
	if s.rebuildDue && s.rebuildRetry.Before(next) {
		next = s.rebuildRetry
	}
	return next
}

// startOfDay is the first moment of the day of now in zone: its midnight, or, on a day whose clock
// skips midnight (a zone that changes its clock at 00:00), the first moment that belongs to it.
func startOfDay(now time.Time, zone *time.Location) time.Time {
	year, month, day := now.In(zone).Date()
	start := time.Date(year, month, day, 0, 0, 0, 0, zone)
	for range dayStartSearch {
		if _, _, startDay := start.In(zone).Date(); startDay == day {
			return start
		}
		start = start.Add(time.Minute) // Date answered a moment of the day before the skipped midnight
	}
	return start
}

// dayStartSearch bounds the minutes startOfDay steps over a skipped midnight: clocks skip an hour
// at most, half an hour in a few zones.
const dayStartSearch = 3 * 60

// nextStartOfDay is the start of the day after the one that starts at day, from the calendar, so a
// day of 23 or 25 hours ends at its own midnight.
func nextStartOfDay(day time.Time, zone *time.Location) time.Time {
	local := day.In(zone)
	year, month, date := local.Date()
	for offset := 1; ; offset++ {
		next := startOfDay(time.Date(year, month, date+offset, 12, 0, 0, 0, zone), zone)
		if next.After(day) {
			return next
		}
	}
}

// stateRank orders the states a run passes; a run never moves to a lower rank (B62), and an ended
// one ranks highest.
func stateRank(state model.RunState) int {
	if !slices.Contains([]model.RunState{model.RunStateWaiting, model.RunStateQueued, model.RunStateRunning}, state) {
		return len(model.RunStates())
	}
	return slices.Index(model.RunStates(), state)
}

func toFigureRun(run model.Run) figureRun {
	ended := run.FinishedAt
	if ended == nil {
		ended = run.CancelledAt
	}
	return figureRun{
		project: run.Project, state: run.State, verdict: run.Verdict, requestedAt: run.CreatedAt, endedAt: ended,
		queuedAt: run.QueuedAt, slotGranted: run.Stages.SlotGranted,
	}
}

func timeToVerdict(run figureRun) time.Duration { return max(run.endedAt.Sub(run.requestedAt), 0) }

func queueWait(run figureRun) time.Duration { return max(run.slotGranted.Sub(*run.queuedAt), 0) }

// sortedDurations are samples kept in order, for exact percentiles at any time.
type sortedDurations []time.Duration

func (d *sortedDurations) add(duration time.Duration) {
	position, _ := slices.BinarySearch(*d, duration)
	*d = slices.Insert(*d, position, duration)
}

func (d *sortedDurations) remove(duration time.Duration) {
	if position, found := slices.BinarySearch(*d, duration); found {
		*d = slices.Delete(*d, position, position+1)
	}
}

// percentile is the nearest-rank value under which the share of the samples lie; nil without one.
func (d sortedDurations) percentile(share float64) *time.Duration {
	return model.PercentileOfSorted(d, share)
}

// waitExpiry is when a counted queue wait leaves the window.
type waitExpiry struct {
	run    uuid.UUID
	leaves time.Time
}

// waitExpiries is a min-heap of waitExpiry by leaves (container/heap).
type waitExpiries []waitExpiry

func (w waitExpiries) Len() int           { return len(w) }
func (w waitExpiries) Less(i, j int) bool { return w[i].leaves.Before(w[j].leaves) }
func (w waitExpiries) Swap(i, j int)      { w[i], w[j] = w[j], w[i] }

func (w *waitExpiries) Push(item any) {
	if expiry, isExpiry := item.(waitExpiry); isExpiry {
		*w = append(*w, expiry)
	}
}

func (w *waitExpiries) Pop() any {
	old := *w
	last := old[len(old)-1]
	*w = old[:len(old)-1]
	return last
}
