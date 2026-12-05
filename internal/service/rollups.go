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

// rollUp computes the Insights rollups (design B118) of every day from the earlier of from and the
// day after the last final one, through today, oldest first: each day from its facts and the fix
// loops' state before it, a bounded read and one transaction per day. The days before today are
// final once computed; today is computed again with every batch. A changed TIME_ZONE, or no
// rollup yet, computes every day of the retention. It runs in the fact service's own loop, after
// the facts were written, never on a run's path (B41).
func (s *FactService) rollUp(ctx context.Context, from time.Time) {
	if s.rollups == nil {
		return
	}
	we := wideevent.Begin(s.emitter, "facts.roll_up")
	defer we.Emit()
	ctx = wideevent.NewContext(ctx, we)
	started := time.Now()
	today := midnight(s.now(), s.timeZone)
	first, err := s.firstDayDue(ctx, midnight(from, s.timeZone), today)
	if err != nil {
		we.Failure(err)
		return
	}
	days := 0
	for day := first; !day.After(today); day = day.AddDate(0, 0, 1) {
		if err := s.rollUpDay(ctx, day); err != nil {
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

// firstDayDue is the first day to compute: from, or the day after the last final one when that is
// earlier; the first day of the retention without a final day or after a change of TIME_ZONE.
func (s *FactService) firstDayDue(ctx context.Context, from, today time.Time) (time.Time, error) {
	var through *repository.RollupsThrough
	err := s.withBound(ctx, func(ctx context.Context) error {
		var err error
		through, err = s.rollups.Through(ctx)
		return err
	})
	if err != nil {
		return time.Time{}, err
	}
	if through == nil || through.TimeZone != s.timeZone.String() {
		return today.AddDate(0, 0, -s.retentionDays), nil
	}
	next := time.Date(through.Day.Year(), through.Day.Month(), through.Day.Day()+1, 0, 0, 0, 0, s.timeZone)
	if from.Before(next) {
		return from, nil
	}
	return next, nil
}

// rollUpDay computes one day's rollups and writes them in place of the day's earlier ones.
func (s *FactService) rollUpDay(ctx context.Context, day time.Time) error {
	ends := day.AddDate(0, 0, 1)
	return s.withBound(ctx, func(ctx context.Context) error {
		facts, err := s.rollups.FactsOfDay(ctx, day, ends)
		if err != nil {
			return err
		}
		before, err := s.rollups.LoopStatesBefore(ctx, day)
		if err != nil {
			return err
		}
		rollups, states := model.RollUpDay(day, ends, facts, before)
		return s.rollups.ReplaceDay(ctx, day, rollups, states)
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

// earliestEnd is when the earliest of runs ended; ok is false for runs without an end.
func earliestEnd(runs []model.Run) (time.Time, bool) {
	var earliest time.Time
	for _, run := range runs {
		if run.FinishedAt != nil && (earliest.IsZero() || run.FinishedAt.Before(earliest)) {
			earliest = *run.FinishedAt
		}
	}
	return earliest, !earliest.IsZero()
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
