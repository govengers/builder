package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	wideevent "github.com/govengers/wide-event-logger"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/repository"
)

// rollUp computes the Insights rollups (design B118) of the days due, oldest first, each from its
// facts and the fix loops' state before it, one bounded read and one transaction per day: from the
// earliest day the dirty set marks (a batch, a late fact, the catch-up, the attach of a staged
// partition marked it with the facts' change) or the day after the last final one, when earlier,
// through today; every day after a dirty one is computed too, since its loops start from the day
// before. A day's transaction clears the marks this pass read of the UTC days it is the last to
// overlap, so a mark set meanwhile stays, and a crash between a change and its pass loses nothing.
// Without a final day, or after a change of TIME_ZONE, every day of the retention is due. It runs in
// the fact service's own loop, never on a run's path (B41).
func (s *FactService) rollUp(ctx context.Context) {
	if s.rollups == nil {
		return
	}
	we := wideevent.Begin(s.emitter, "facts.roll_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	started, now := time.Now(), s.now()
	today := midnight(now, s.timeZone)
	first, dirty, err := s.daysDue(ctx, today)
	if err != nil {
		we.Failure(err)
		return
	}
	days := 0
	for day := first; !day.After(today); day = day.AddDate(0, 0, 1) {
		ends := day.AddDate(0, 0, 1)
		cleared := dirty
		for index, mark := range dirty { // sorted by day: those the day is the last to overlap
			if mark.Ends().After(ends) {
				cleared, dirty = dirty[:index], dirty[index:]
				break
			}
			if index == len(dirty)-1 {
				dirty = nil
			}
		}
		if err := s.rollUpDay(ctx, day, ends, now, cleared); err != nil {
			we.Int("rollups.days", days).Failure(err)
			return
		}
		days++
	}
	if yesterday := today.AddDate(0, 0, -1); !yesterday.Before(first) {
		if err := s.withBound(ctx, func(ctx context.Context) error { return s.rollups.SetThrough(ctx, yesterday, s.timeZone.String()) }); err != nil {
			we.Int("rollups.days", days).Failure(err)
			return
		}
	}
	we.Int("rollups.days", days).String("rollups.first_day", first.Format(time.DateOnly)).
		Int64("rollups.duration_ms", time.Since(started).Milliseconds()).Success()
}

// daysDue answers the first day to compute and the marks read, oldest first: the day after the
// last final one (every day of the retention without one or after a change of TIME_ZONE), or the
// first day of the time zone a marked UTC day overlaps, when earlier, never before the retention.
func (s *FactService) daysDue(ctx context.Context, today time.Time) (time.Time, []repository.DirtyDay, error) {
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
	retained := today.AddDate(0, 0, -s.retentionDays)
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
		first = retained // a mark of a day past the retention is cleared by the first day computed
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

// expireRollups deletes the rollups of the days past the retention.
func (s *FactService) expireRollups(ctx context.Context) error {
	if s.rollups == nil {
		return nil
	}
	first := midnight(s.now(), s.timeZone).AddDate(0, 0, -s.retentionDays)
	_, err := s.rollups.DeleteBefore(ctx, first)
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
