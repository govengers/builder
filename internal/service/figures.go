package service

import (
	"context"
	"errors"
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

// queueWaitWindow is the stretch the median queue wait looks back over.
const queueWaitWindow = time.Hour

// FiguresService keeps the figures of the Live page (B43) in memory, maintained from the run
// transitions the Dispatcher reads after each change of the record, and rebuilt from the record
// at its start and after the feed reconnected (Resync). A read costs no query, a transition no
// write (B5): the transitions are written already, and the aggregate is a projection of them.
// Every batch of changes is applied under one lock and announced once, so a snapshot never counts
// a run in two states. "Today" is the day in the configured time zone.
//
// Each replica keeps its own aggregate from the shared record; the slots are the replica's own,
// so with several replicas (B50, version 2) the slots move to the agents' registry and the counts
// stay right as they are.
type FiguresService struct {
	runs    *repository.RunRepository
	slots   func() (inUse, total int)
	zone    *time.Location
	now     func() time.Time
	emitter wideevent.Emitter

	mutex   sync.Mutex
	entries map[uuid.UUID]figureRun
	notify  func()
	wake    chan struct{}
}

// figureRun is what the figures need of one run.
type figureRun struct {
	project     string
	state       model.RunState
	verdict     model.Verdict
	requestedAt time.Time
	endedAt     *time.Time
	queuedAt    *time.Time
	slotGranted *time.Time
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
	return &FiguresService{
		runs: options.RunRepository, slots: options.Slots, zone: options.TimeZone, now: now, emitter: options.Emitter,
		entries: map[uuid.UUID]figureRun{}, notify: func() {}, wake: make(chan struct{}, 1),
	}, nil
}

// Observe applies the runs the Dispatcher read after a batch of changes and announces the new
// figures once. A run read older than what the figures hold (a state it already left) is
// ignored: a state never goes back (B62).
func (s *FiguresService) Observe(_ context.Context, runs []model.Run) {
	if len(runs) == 0 {
		return
	}
	s.mutex.Lock()
	for _, run := range runs {
		if known, found := s.entries[run.ID]; found && stateRank(run.State) < stateRank(known.state) {
			continue
		}
		s.entries[run.ID] = toFigureRun(run)
	}
	s.prune()
	notify := s.notify
	s.mutex.Unlock()
	notify()
	s.signal()
}

// Resync rebuilds the figures from the record: at the start and whenever the change feed
// reconnected and may have missed changes. A failure keeps the figures as they were.
func (s *FiguresService) Resync(ctx context.Context) {
	we := wideevent.Begin(s.emitter, "figures.rebuild")
	defer we.Emit()
	now := s.now()
	runs, err := s.runs.ForFigures(wideevent.NewContext(ctx, we), s.startOfDay(now), now.Add(-queueWaitWindow))
	if err != nil {
		we.Failure(err)
		return
	}
	entries := make(map[uuid.UUID]figureRun, len(runs))
	for _, run := range runs {
		entries[run.ID] = toFigureRun(run)
	}
	s.mutex.Lock()
	s.entries = entries
	s.prune()
	notify := s.notify
	s.mutex.Unlock()
	notify()
	s.signal()
	we.Int("figures.runs", len(entries)).Success()
}

// Run moves the figures along while no run changes: at midnight a new day starts, and a queue
// wait leaves the last hour's median. Each is a deadline the next change of the figures sets,
// never a poll (B1). It returns when ctx ends.
func (s *FiguresService) Run(ctx context.Context) error {
	for {
		timer := time.NewTimer(s.nextExpiry().Sub(s.now()))
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-s.wake:
			timer.Stop()
		case <-timer.C:
			s.mutex.Lock()
			s.prune()
			notify := s.notify
			s.mutex.Unlock()
			notify()
		}
	}
}

// Snapshot answers the figures of a project, or of every project for an empty project.
func (s *FiguresService) Snapshot(project string) model.RunFigures {
	now := s.now()
	startOfDay, windowStart := s.startOfDay(now), now.Add(-queueWaitWindow)
	figures := model.RunFigures{Day: now.In(s.zone).Format(time.DateOnly), TimeZone: s.zone.String()}
	var toVerdict, waits []time.Duration
	s.mutex.Lock()
	for _, run := range s.entries {
		if project != "" && run.project != project {
			continue
		}
		count(&figures, run, startOfDay)
		if run.state == model.RunStateFinished && run.endedAt != nil && !run.endedAt.Before(startOfDay) {
			toVerdict = append(toVerdict, max(run.endedAt.Sub(run.requestedAt), 0))
		}
		if run.slotGranted != nil && run.queuedAt != nil && !run.slotGranted.Before(windowStart) {
			waits = append(waits, max(run.slotGranted.Sub(*run.queuedAt), 0))
		}
	}
	s.mutex.Unlock()
	figures.TimeToVerdictMedian = model.Percentile(toVerdict, 0.5)
	figures.TimeToVerdictPercentile90 = model.Percentile(toVerdict, 0.9)
	figures.QueueWaitMedian = model.Percentile(waits, 0.5)
	figures.SlotsInUse, figures.SlotsTotal = s.slots()
	return figures
}

// Feed is the engine's change feed: the record's changes from inner, and a change of
// FiguresTable whenever the figures changed, so a live read of them is re-run after the figures
// applied a change, never before.
func (s *FiguresService) Feed(inner livewire.ChangeFeed) livewire.ChangeFeed {
	return figuresFeed{inner: inner, figures: s}
}

type figuresFeed struct {
	inner   livewire.ChangeFeed
	figures *FiguresService
}

func (f figuresFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	f.figures.mutex.Lock()
	f.figures.notify = func() { onChange(livewire.Change{Table: FiguresTable, Operation: livewire.ChangeUpdate}) }
	f.figures.mutex.Unlock()
	return f.inner.Run(ctx, onChange, onResync)
}

func count(figures *model.RunFigures, run figureRun, startOfDay time.Time) {
	switch run.state {
	case model.RunStateWaiting:
		figures.Waiting++
	case model.RunStateQueued:
		figures.Queued++
	case model.RunStateRunning:
		figures.Running++
	case model.RunStateFinished:
		if run.endedAt == nil || run.endedAt.Before(startOfDay) {
			return
		}
		switch run.verdict {
		case model.VerdictGreen:
			figures.Green++
		case model.VerdictRed:
			figures.Red++
		case model.VerdictErrored:
			figures.Errored++
		}
	case model.RunStateCancelled:
	}
}

// prune drops the runs no figure counts any more: ended before today, with no queue wait in the
// last hour. Call it with the mutex held.
func (s *FiguresService) prune() {
	now := s.now()
	startOfDay, windowStart := s.startOfDay(now), now.Add(-queueWaitWindow)
	for id, run := range s.entries {
		endedEarlier := run.endedAt != nil && run.endedAt.Before(startOfDay)
		waitedEarlier := run.slotGranted == nil || run.slotGranted.Before(windowStart)
		if endedEarlier && waitedEarlier {
			delete(s.entries, id)
		}
	}
}

// nextExpiry is when the figures change without a change of the record: the next midnight, or
// the first queue wait to leave the last hour.
func (s *FiguresService) nextExpiry() time.Time {
	now := s.now()
	next := s.startOfDay(now).AddDate(0, 0, 1)
	s.mutex.Lock()
	defer s.mutex.Unlock()
	for _, run := range s.entries {
		if run.slotGranted == nil {
			continue
		}
		if leaves := run.slotGranted.Add(queueWaitWindow); leaves.After(now) && leaves.Before(next) {
			next = leaves
		}
	}
	return next
}

func (s *FiguresService) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *FiguresService) startOfDay(now time.Time) time.Time {
	local := now.In(s.zone)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, s.zone)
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
