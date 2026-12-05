package service

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// rollUp computes the Insights rollups (design B118) of the days due, oldest first, each from its
// facts and the fix loops' state before it, one bounded read and one transaction per day: from the
// earliest day the dirty set marks (a batch, a late fact, the catch-up, the attach of a staged
// partition marked it with the facts' change) or the day after the last final one, when earlier,
// through today; every day after a marked one is computed too, since its loops start from the day
// before. The marks this pass read go only with today's transaction, the end of that chain: a pass
// cut off at any day leaves them, and the next one computes the chain again from its start. A mark
// set meanwhile stays. A day that fails stops the pass there, since every later day depends on it:
// the event says so, and the stuck-day gauge grows with the age of the oldest mark until a pass
// reaches today. Without a final day, or after a change of TIME_ZONE, every day of the retention is
// due. It runs in the fact service's own loop, never on a run's path (B41).
func (s *FactService) rollUp(ctx context.Context) {
	if s.rollups == nil {
		return
	}
	we := wideevent.Begin(s.emitter, "facts.roll_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	started, now := time.Now(), s.now()
	today := midnight(now, s.timeZone)
	first, dirty, err := s.daysDue(ctx, now)
	if err != nil {
		s.rollupLag.failed(nil)
		we.Failure(err)
		return
	}
	days := 0
	for day := first; !day.After(today); day = day.AddDate(0, 0, 1) {
		var cleared []repository.DirtyDay
		if day.Equal(today) {
			cleared = dirty
		}
		if err := s.rollUpDay(ctx, day, day.AddDate(0, 0, 1), now, cleared); err != nil {
			s.rollupLag.failed(dirty)
			we.Int("rollups.days", days).String("rollups.stuck_day", day.Format(time.DateOnly)).Failure(err)
			return
		}
		days++
	}
	if err := s.withBound(ctx, func(ctx context.Context) error {
		return s.rollups.SetThrough(ctx, today.AddDate(0, 0, -1), s.timeZone.String())
	}); err != nil {
		we.Int("rollups.days", days).Failure(err) // the marks are gone: the next pass starts after the old final day
		return
	}
	s.rollupLag.succeeded()
	we.Int("rollups.days", days).String("rollups.first_day", first.Format(time.DateOnly)).
		Int64("rollups.duration_ms", time.Since(started).Milliseconds()).Success()
}

// daysDue answers the first day to compute and the marks read, oldest first: the day after the
// last final one (every day of the retention without one or after a change of TIME_ZONE), or the
// first day of the time zone a marked UTC day overlaps, when earlier, never before the retention.
func (s *FactService) daysDue(ctx context.Context, now time.Time) (time.Time, []repository.DirtyDay, error) {
	var through *repository.RollupsThrough
	var dirty []repository.DirtyDay
	err := s.withBound(ctx, func(ctx context.Context) error {
		var err error
		if through, err = s.rollups.Through(ctx); err != nil {
			return err
		}
		dirty, err = s.rollups.DirtyDays(ctx)
		return err
	})
	if err != nil {
		return time.Time{}, nil, err
	}
	retained := s.retained(now).FirstDay
	first := retained
	if through != nil && through.TimeZone == s.timeZone.String() {
		first = time.Date(through.Day.Year(), through.Day.Month(), through.Day.Day()+1, 0, 0, 0, 0, s.timeZone)
	}
	for _, mark := range dirty {
		if day := midnight(mark.UTCDay, s.timeZone); day.Before(first) {
			first = day
		}
	}
	if first.Before(retained) {
		first = retained // a mark of a day past the retention goes with today's transaction
	}
	return first, dirty, nil
}

// rollUpDay computes one day's rollups, counted up to now, and writes them in place of the day's
// earlier ones, clearing the marks cleared in the same transaction.
func (s *FactService) rollUpDay(ctx context.Context, day, ends, now time.Time, cleared []repository.DirtyDay) error {
	return s.withBound(ctx, func(ctx context.Context) error {
		facts, err := s.rollups.FactsOfDay(ctx, day, ends)
		if err != nil {
			return err
		}
		before, err := s.rollups.LoopStatesBefore(ctx, day)
		if err != nil {
			return err
		}
		rollups, states := model.RollUpDay(day, ends, now, facts, before)
		return s.rollups.ReplaceDay(ctx, day, rollups, states, cleared)
	})
}

// expireRollups deletes the rollups of the days past the retention, the facts' cutoff (B118).
func (s *FactService) expireRollups(ctx context.Context) error {
	if s.rollups == nil {
		return nil
	}
	_, err := s.rollups.DeleteBefore(ctx, s.retained(s.now()).FirstDay)
	return err
}

// withBound runs work with factAttemptTimeout.
func (s *FactService) withBound(ctx context.Context, work func(ctx context.Context) error) error {
	bounded, cancel := context.WithTimeout(ctx, factAttemptTimeout)
	defer cancel()
	return work(bounded)
}

// midnight is the start of t's day in location.
func midnight(t time.Time, location *time.Location) time.Time {
	local := t.In(location)
	return time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, location)
}

// InsightsService answers the Insights page's read (B118): a scope's rollups of the last weeks,
// every day and every week, in the server's TIME_ZONE.
type InsightsService struct {
	rollups  *repository.RollupRepository
	timeZone *time.Location
	now      func() time.Time
}

// InsightsServiceOptions are the dependencies of an InsightsService; RollupRepository and TimeZone
// are required, Now replaces the clock in tests.
type InsightsServiceOptions struct {
	RollupRepository *repository.RollupRepository
	TimeZone         *time.Location
	Now              func() time.Time
}

// The weeks an Insights read covers: at least one, at most MaximumInsightsWeeks, DefaultInsightsWeeks unless asked.
const (
	DefaultInsightsWeeks = 8
	MaximumInsightsWeeks = 26
)

// NewInsightsService fails without its dependencies.
func NewInsightsService(options *InsightsServiceOptions) (*InsightsService, error) {
	if options == nil || options.RollupRepository == nil || options.TimeZone == nil {
		return nil, errors.New("insights service: RollupRepository and TimeZone are required")
	}
	now := options.Now
	if now == nil {
		now = time.Now
	}
	return &InsightsService{rollups: options.RollupRepository, timeZone: options.TimeZone, now: now}, nil
}

// Insights answers project's rollups ("" for every project) of the last weeks, the current week
// last: one per day, a day without runs empty, and one per week (Monday to Sunday), which adds
// up the counts and sums and carries no percentile.
func (s *InsightsService) Insights(ctx context.Context, project string, weeks int) (*model.Insights, error) {
	if weeks < 1 || weeks > MaximumInsightsWeeks {
		return nil, fmt.Errorf("%w: weeks must be 1 to %d", model.ErrInvalid, MaximumInsightsWeeks)
	}
	today := midnight(s.now(), s.timeZone)
	first := today.AddDate(0, 0, -(int(today.Weekday())+6)%7-7*(weeks-1)) // the Monday weeks-1 weeks before this week's
	rollups, err := s.rollups.Rollups(ctx, project, first, today)
	if err != nil {
		return nil, err
	}
	return model.InsightsOf(first, today, s.timeZone.String(), rollups), nil
}

// rollupLag is how long the rollups have been due without a pass that reached today (B118): from
// the oldest mark a failed pass read, or from its first failure when it read none; none once a
// pass reached today. A mark outlives a restart, so the age does too.
type rollupLag struct {
	mutex sync.Mutex
	since time.Time
}

// failed records a pass that stopped before today, with the marks it read.
func (l *rollupLag) failed(marks []repository.DirtyDay) {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.since.IsZero() {
		l.since = time.Now()
	}
	for _, mark := range marks {
		if mark.MarkedAt.Before(l.since) {
			l.since = mark.MarkedAt
		}
	}
}

// succeeded records a pass that reached today.
func (l *rollupLag) succeeded() {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	l.since = time.Time{}
}

// seconds is the gauge builder_rollup_stuck_day_seconds: 0 unless a pass is stuck.
func (l *rollupLag) seconds() float64 {
	l.mutex.Lock()
	defer l.mutex.Unlock()
	if l.since.IsZero() {
		return 0
	}
	return time.Since(l.since).Seconds()
}
