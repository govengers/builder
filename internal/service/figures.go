package service

import (
	"cmp"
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

// The figures' windows, the bounds of a rebuild and its retries, and the samples' capacity.
const (
	queueWaitWindow       = time.Hour
	rebuildTimeout        = 30 * time.Second
	rebuildFirstRetry     = time.Second
	rebuildMaximumBackoff = time.Minute
	// maximumSamples bounds each sample set of a scope (today's times to verdict, the last hour's
	// queue waits): past it a run's duration is not sampled and the figures say so (Truncated).
	// An insert searches the chunks of samples and moves at most a chunk (sortedDurations).
	maximumSamples = 200_000
)

// FiguresService keeps the figures of the Live page (B43) in memory: incremental aggregates per
// project and of all projects, maintained from the run transitions the Dispatcher reads after
// each change of the record. A batch costs work in proportion to its runs, a snapshot a constant
// (the exact percentiles are read from sorted samples); nothing per batch or per snapshot walks
// every run the figures hold. Every batch is applied under one lock and announced once, so a
// snapshot never counts a run in two states. "Today" is the day in the configured time zone.
//
// The figures are rebuilt from the record (one consistent snapshot, paged, bounded in time) at
// the start, after every reconnect of the change feed and after the clock went back a day, on a
// goroutine of the service's own (Run), never on the Dispatcher's, and outside the lock: the
// rebuild builds new figures, sorts their samples once and swaps them in, applying what was
// observed meanwhile (one newest read per run). Until a rebuild succeeds the figures say so
// (Rebuilding) and it is retried with backoff; the waits keep leaving the hour meanwhile.
//
// Capacity: one entry per open run and per run that ended today or yesterday (about 200 bytes),
// one sample per run finished today and per queue wait of the last hour, at most maximumSamples
// per sample set of a scope; the figures of a day of 100 000 runs take about 30 MB.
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
	state         *figuresState
	rebuilding    bool                    // the figures may lag the record until a rebuild succeeds
	rebuildDue    bool                    // Run starts a rebuild once rebuildRetry passed
	rebuildRetry  time.Time               // when a failed rebuild is tried again; zero while none failed
	backoff       time.Duration           // the wait after the next failure
	duringRebuild map[uuid.UUID]model.Run // the newest read of each run observed while a rebuild reads; nil otherwise

	changed chan struct{} // an announcement for the engine's feed (Feed)
	wake    chan struct{} // Run recomputes its deadline or rebuilds

	// read is the rebuild's read of the record (RunRepository.ForFigures); armed, when set, is
	// told every wait Run arms. Tests replace them.
	read  func(ctx context.Context, endedSince, slotSince time.Time, each func([]model.Run) error) error
	armed func(wait time.Duration)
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
		state:   newFiguresState(startOfDay(now(), options.TimeZone), options.TimeZone),
		changed: make(chan struct{}, 1), wake: make(chan struct{}, 1), backoff: rebuildFirstRetry,
	}
	service.read = service.runs.ForFigures
	return service, nil
}

// Observe applies the runs the Dispatcher read after a batch of changes and announces the new
// figures once. A run read older than what the figures hold (a state it already left) is
// ignored: a state never goes back (B62), and a boundary once known stays.
func (s *FiguresService) Observe(_ context.Context, runs []model.Run) {
	if len(runs) == 0 {
		return
	}
	s.mutex.Lock()
	s.state.apply(runs, s.now().Add(-queueWaitWindow))
	if s.duringRebuild != nil {
		for _, run := range runs {
			if known, found := s.duringRebuild[run.ID]; !found || stateRank(run.State) >= stateRank(known.State) {
				s.duringRebuild[run.ID] = run
			}
		}
	}
	s.mutex.Unlock()
	s.announce()
	s.signal() // a wait it counted may leave the hour before Run's deadline
}

// Resync asks Run for a rebuild from the record: at the start, and whenever the change feed
// reconnected and may have missed changes. It returns at once; the figures say they are
// rebuilding until the rebuild succeeded.
func (s *FiguresService) Resync(context.Context) {
	s.mutex.Lock()
	s.askRebuild()
	s.mutex.Unlock()
	s.announce()
	s.signal()
}

// askRebuild marks a rebuild due now. Call it with the mutex held.
func (s *FiguresService) askRebuild() {
	s.rebuilding, s.rebuildDue, s.rebuildRetry = true, true, time.Time{}
}

// SlotsChanged announces the figures when the slots in use changed (the Scheduler's Changed).
func (s *FiguresService) SlotsChanged() { s.announce() }

// Run rebuilds the figures when asked and moves them along while no run changes: at midnight a
// new day starts, and a queue wait leaves the last hour. Each is a deadline, never a poll (B1);
// a boundary that is due is handled before the next deadline is set, also while a rebuild reads
// on its own goroutine. It returns when ctx ends and the rebuild it started returned.
func (s *FiguresService) Run(ctx context.Context) error {
	var rebuilt chan struct{} // closed when the running rebuild returned; nil while none runs
	defer func() {
		if rebuilt != nil {
			<-rebuilt
		}
	}()
	for {
		s.expire()
		if rebuilt == nil && s.rebuildIsDue() {
			rebuilt = make(chan struct{})
			go s.rebuild(ctx, rebuilt)
		}
		wait := max(s.nextDeadline(rebuilt != nil).Sub(s.now()), 0)
		if s.armed != nil {
			s.armed(wait)
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-rebuilt:
			rebuilt = nil
			timer.Stop()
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
	figures.Rebuilding, figures.Truncated = s.rebuilding, s.state.truncated(now)
	if scope, found := s.state.scopes[project]; found {
		figures.Waiting, figures.Queued, figures.Running = scope.waiting, scope.queued, scope.running
		figures.Green, figures.Red, figures.Errored = scope.verdicts[model.VerdictGreen], scope.verdicts[model.VerdictRed], scope.verdicts[model.VerdictErrored]
		figures.TimeToVerdictMedian = scope.toVerdict.percentile(0.5)
		figures.TimeToVerdictPercentile90 = scope.toVerdict.percentile(0.9)
		figures.QueueWaitMedian = scope.waits.percentile(0.5)
		figures.Saved = scope.saved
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

// expire moves the figures past every boundary that is due: the waits that left the last hour
// and the start of a new day, announced once. A clock that went back before today's start asks
// for a rebuild: the waits that left the hour and yesterday's verdicts are not kept to restore.
func (s *FiguresService) expire() {
	now := s.now()
	today := startOfDay(now, s.zone)
	s.mutex.Lock()
	changed := s.state.expire(now)
	if today.After(s.state.day) {
		s.state.startDay(today)
		changed = true
	} else if today.Before(s.state.day) && !s.rebuildDue {
		s.askRebuild()
		changed = true
	}
	s.mutex.Unlock()
	if changed {
		s.announce()
	}
}

func (s *FiguresService) rebuildIsDue() bool {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	return s.rebuildDue && !s.now().Before(s.rebuildRetry)
}

// rebuild reads the figures from the record, a unit of work of its own bounded by
// rebuildTimeout, into new figures outside the lock, then swaps them in with what was observed
// meanwhile applied again; a failure keeps the figures as they were, marked rebuilding, and
// retries after a backoff. It closes done when it returns.
func (s *FiguresService) rebuild(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	we := wideevent.Begin(s.emitter, "figures.rebuild")
	defer we.Emit()
	defer func() {
		if recovered := recover(); recovered != nil { // CON-001
			s.rebuildFailed(we, fmt.Errorf("the rebuild panicked: %v", recovered))
		}
	}()
	s.mutex.Lock()
	s.rebuildDue, s.duringRebuild = false, map[uuid.UUID]model.Run{}
	s.mutex.Unlock()
	attempt, cancel := context.WithTimeout(wideevent.NewContext(ctx, we), rebuildTimeout)
	defer cancel()
	now := s.now()
	fresh := newFiguresState(startOfDay(now, s.zone), s.zone)
	fresh.loading = true
	read := 0
	err := s.read(attempt, startOfDay(fresh.day.Add(-time.Hour), s.zone), now.Add(-queueWaitWindow),
		func(page []model.Run) error {
			fresh.apply(page, now.Add(-queueWaitWindow))
			read += len(page)
			return nil
		})
	if err != nil {
		s.rebuildFailed(we, err)
		return
	}
	fresh.loaded()
	s.mutex.Lock()
	observed := make([]model.Run, 0, len(s.duringRebuild))
	for _, run := range s.duringRebuild {
		observed = append(observed, run)
	}
	fresh.apply(observed, s.now().Add(-queueWaitWindow))
	s.state, s.duringRebuild = fresh, nil
	s.rebuilding = s.rebuildDue // a resync during the rebuild asks for another
	s.rebuildRetry, s.backoff = time.Time{}, rebuildFirstRetry
	s.mutex.Unlock()
	s.announce()
	we.Int("figures.runs", read).Int("figures.observed_meanwhile", len(observed)).Success()
}

// rebuildFailed keeps the figures, marked rebuilding, and sets the retry after the backoff.
func (s *FiguresService) rebuildFailed(we *wideevent.Event, err error) {
	s.mutex.Lock()
	s.duringRebuild = nil
	s.rebuildDue, s.rebuildRetry = true, s.now().Add(s.backoff)
	s.backoff = min(2*s.backoff, rebuildMaximumBackoff)
	s.mutex.Unlock()
	we.Failure(err)
}

// nextDeadline is the next moment the figures change without a change of the record: the next
// midnight, the first queue wait to leave the last hour, or a due rebuild, unless one is active:
// Run starts the due one when the active one returned, an event, not a deadline.
func (s *FiguresService) nextDeadline(rebuildActive bool) time.Time {
	s.mutex.Lock()
	defer s.mutex.Unlock()
	next := nextStartOfDay(s.state.day, s.zone)
	if s.state.expiries.Len() > 0 && s.state.expiries[0].leaves.Before(next) {
		next = s.state.expiries[0].leaves
	}
	if !s.state.waitsOmittedUntil.IsZero() && s.state.waitsOmittedUntil.Before(next) {
		next = s.state.waitsOmittedUntil // the figures stop saying truncated then
	}
	if s.rebuildDue && !rebuildActive && s.rebuildRetry.Before(next) {
		next = s.rebuildRetry
	}
	return next
}

// figuresState are the figures of one day: an entry per run they know, the aggregates per scope
// and the counted queue waits by when they leave the window. The service guards the one it
// shows with its mutex; a rebuild builds a new one alone and swaps it in.
type figuresState struct {
	zone     *time.Location
	day      time.Time // the start of today
	nextDay  time.Time // the start of tomorrow, from the calendar
	entries  map[uuid.UUID]figureRun
	scopes   map[string]*aggregate // by project; "" is every project
	expiries waitExpiries          // the counted queue waits by when they leave the window
	loading  bool                  // samples are appended unsorted until loaded sorts them once
	// verdictsTruncated says a time to verdict of today was left out at capacity; a new day
	// starts without. waitsOmittedUntil is when the last queue wait left out at capacity leaves
	// the hour: the figures say they are truncated until then, a new day or not.
	verdictsTruncated bool
	waitsOmittedUntil time.Time
}

// truncated answers whether a sample the figures hold no more room for still counts at now.
func (f *figuresState) truncated(now time.Time) bool {
	return f.verdictsTruncated || now.Before(f.waitsOmittedUntil)
}

// figureRun is what the figures need of one run, and which of its durations are sampled.
type figureRun struct {
	id             uuid.UUID
	project        string
	state          model.RunState
	verdict        model.Verdict
	requestedAt    time.Time
	endedAt        *time.Time
	queuedAt       *time.Time
	slotGranted    *time.Time
	saved          time.Duration // the execution an answer from the record saved (B74)
	part           bool          // a part of a split run (B136): its verdict is not counted
	verdictSampled bool          // its time to verdict is a sample of today's
	waitCounted    bool          // its queue wait is a sample of the last hour's
}

// aggregate are the figures of one scope.
type aggregate struct {
	waiting, queued, running int
	verdicts                 map[model.Verdict]int
	saved                    time.Duration   // by today's runs answered from the record (B74)
	toVerdict                sortedDurations // of today's finished runs
	waits                    sortedDurations // of the queue waits of the last hour
}

func newFiguresState(today time.Time, zone *time.Location) *figuresState {
	return &figuresState{
		zone: zone, day: today, nextDay: nextStartOfDay(today, zone), entries: map[uuid.UUID]figureRun{}, scopes: map[string]*aggregate{},
	}
}

// apply puts each run's newest state into the aggregates, merged with what is known of it: a
// boundary once known stays (an older read lacks it), and a run's samples leave and join with
// its counts, in one step.
func (f *figuresState) apply(runs []model.Run, windowStart time.Time) {
	for _, run := range runs {
		known, found := f.entries[run.ID]
		if found && stateRank(run.State) < stateRank(known.state) {
			continue
		}
		next := toFigureRun(run)
		if found {
			next.endedAt = cmp.Or(next.endedAt, known.endedAt)
			next.queuedAt = cmp.Or(next.queuedAt, known.queuedAt)
			next.slotGranted = cmp.Or(next.slotGranted, known.slotGranted)
			f.contribute(&known, -1)
			sameWait := known.waitCounted && known.slotGranted.Equal(*next.slotGranted) && known.queuedAt.Equal(*next.queuedAt)
			if known.waitCounted && !sameWait {
				f.removeWait(known) // its expiry stays queued and is skipped as stale (expire)
			}
			next.waitCounted = sameWait
		}
		if !next.waitCounted && next.slotGranted != nil && next.queuedAt != nil && next.slotGranted.After(windowStart) {
			f.addWait(&next)
		}
		f.contribute(&next, 1)
		f.entries[run.ID] = next
	}
}

// contribute adds a run's state and its verdict of today to the aggregates of its scopes, or
// takes them away (sign -1).
func (f *figuresState) contribute(run *figureRun, sign int) {
	// Today is [day, nextDay): a rebuild after the clock went back may read a run that ended after it.
	ended := run.state == model.RunStateFinished && run.endedAt != nil && !run.endedAt.Before(f.day) && run.endedAt.Before(f.nextDay)
	finishedToday := ended && !run.part // a part's verdict is in its split run's (B138)
	sample := sign > 0 && finishedToday
	if sample && f.full(func(scope *aggregate) *sortedDurations { return &scope.toVerdict }) {
		sample, f.verdictsTruncated = false, true
	}
	for _, scope := range f.scopesOf(run.project) {
		switch run.state {
		case model.RunStateWaiting:
			scope.waiting += sign
		case model.RunStateQueued:
			scope.queued += sign
		case model.RunStateRunning:
			scope.running += sign
		case model.RunStateFinished, model.RunStateCancelled:
		}
		if ended {
			scope.saved += time.Duration(sign) * run.saved // a part's too: its split run is never answered itself
		}
		if !finishedToday {
			continue
		}
		scope.verdicts[run.verdict] += sign
		switch {
		case sample:
			scope.toVerdict.add(timeToVerdict(*run), f.loading)
		case sign < 0 && run.verdictSampled:
			scope.toVerdict.remove(timeToVerdict(*run))
		}
	}
	if sign > 0 {
		run.verdictSampled = sample
	}
}

// addWait samples a run's queue wait, room left, and queues when it leaves the window.
func (f *figuresState) addWait(run *figureRun) {
	if f.full(func(scope *aggregate) *sortedDurations { return &scope.waits }) {
		if leaves := run.slotGranted.Add(queueWaitWindow); leaves.After(f.waitsOmittedUntil) {
			f.waitsOmittedUntil = leaves
		}
		return
	}
	for _, scope := range f.scopesOf(run.project) {
		scope.waits.add(queueWait(*run), f.loading)
	}
	run.waitCounted = true
	heap.Push(&f.expiries, waitExpiry{run: run.id, leaves: run.slotGranted.Add(queueWaitWindow)})
}

func (f *figuresState) removeWait(run figureRun) {
	for _, scope := range f.scopesOf(run.project) {
		scope.waits.remove(queueWait(run))
	}
}

// full answers whether every project's sample set (the largest, a superset of each project's)
// holds no room for another sample.
func (f *figuresState) full(samples func(scope *aggregate) *sortedDurations) bool {
	all, found := f.scopes[""]
	return found && samples(all).len() >= maximumSamples
}

// scopesOf answers the aggregates a run of the project counts in: every project's and its own.
func (f *figuresState) scopesOf(project string) []*aggregate {
	scopes := make([]*aggregate, 0, 2)
	for _, name := range []string{"", project} {
		scope, found := f.scopes[name]
		if !found {
			scope = &aggregate{verdicts: map[model.Verdict]int{}}
			f.scopes[name] = scope
		}
		scopes = append(scopes, scope)
	}
	return scopes
}

// expire takes out the queue waits that left the window by now and answers whether any did, or
// whether the last wait left out at capacity did. An expiry of a wait no longer counted with that
// boundary is stale and skipped.
func (f *figuresState) expire(now time.Time) bool {
	changed := false
	if !f.waitsOmittedUntil.IsZero() && !now.Before(f.waitsOmittedUntil) {
		f.waitsOmittedUntil, changed = time.Time{}, true
	}
	for f.expiries.Len() > 0 && !f.expiries[0].leaves.After(now) {
		due, _ := heap.Pop(&f.expiries).(waitExpiry)
		run, found := f.entries[due.run]
		if !found || !run.waitCounted || !run.slotGranted.Add(queueWaitWindow).Equal(due.leaves) {
			continue
		}
		f.removeWait(run)
		run.waitCounted = false
		f.entries[due.run] = run
		changed = true
	}
	return changed
}

// startDay begins a new day: today's verdicts start from none, and the runs that ended before
// yesterday leave (yesterday's stay a day, so a late read of one is still known as ended). Once a
// day, so it may walk the runs.
func (f *figuresState) startDay(today time.Time) {
	entries, expiries, waitsOmittedUntil := f.entries, f.expiries, f.waitsOmittedUntil
	*f = *newFiguresState(today, f.zone)
	f.waitsOmittedUntil = waitsOmittedUntil // the waits left out are still within the hour
	f.loading = true
	yesterday := startOfDay(today.Add(-time.Hour), f.zone)
	for id, run := range entries {
		if run.endedAt != nil && run.endedAt.Before(yesterday) && !run.waitCounted {
			continue
		}
		f.contribute(&run, 1)
		if run.waitCounted {
			for _, scope := range f.scopesOf(run.project) {
				scope.waits.add(queueWait(run), true)
			}
		}
		f.entries[id] = run
	}
	f.expiries = expiries
	f.loaded()
}

// loaded sorts the samples appended while loading, once, and keeps them sorted from then on.
func (f *figuresState) loaded() {
	for _, scope := range f.scopes {
		scope.toVerdict.sort()
		scope.waits.sort()
	}
	f.loading = false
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
	saved := time.Duration(0)
	if run.SavedSeconds != nil {
		saved = time.Duration(*run.SavedSeconds) * time.Second
	}
	return figureRun{
		id: run.ID, project: run.Project, state: run.State, verdict: run.Verdict, requestedAt: run.CreatedAt, endedAt: ended,
		queuedAt: run.QueuedAt, slotGranted: run.Stages.SlotGranted, saved: saved, part: run.IsPart(),
	}
}

func timeToVerdict(run figureRun) time.Duration { return max(run.endedAt.Sub(run.requestedAt), 0) }

func queueWait(run figureRun) time.Duration { return max(run.slotGranted.Sub(*run.queuedAt), 0) }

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
