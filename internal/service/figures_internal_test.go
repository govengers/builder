package service

import (
	"math"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

func TestTheDaysOfTheFiguresFollowTheCalendar(t *testing.T) {
	t.Parallel()
	santiago, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	testCases := []struct {
		name      string
		now       time.Time
		zone      *time.Location
		wantStart time.Time
		wantNext  time.Time
	}{
		{
			// Santiago moves its clock from 00:00 to 01:00 on 6 September 2026: that day has no midnight.
			name: "the evening before a skipped midnight", now: time.Date(2026, 9, 5, 23, 30, 0, 0, santiago), zone: santiago,
			wantStart: time.Date(2026, 9, 5, 0, 0, 0, 0, santiago), wantNext: time.Date(2026, 9, 6, 1, 0, 0, 0, santiago),
		},
		{
			name: "a day without a midnight starts at its first moment", now: time.Date(2026, 9, 6, 12, 0, 0, 0, santiago), zone: santiago,
			wantStart: time.Date(2026, 9, 6, 1, 0, 0, 0, santiago), wantNext: time.Date(2026, 9, 7, 0, 0, 0, 0, santiago),
		},
		{
			name: "a day of 23 hours", now: time.Date(2026, 3, 29, 12, 0, 0, 0, berlin), zone: berlin,
			wantStart: time.Date(2026, 3, 29, 0, 0, 0, 0, berlin), wantNext: time.Date(2026, 3, 30, 0, 0, 0, 0, berlin),
		},
		{
			name: "a day of 25 hours", now: time.Date(2026, 10, 25, 12, 0, 0, 0, berlin), zone: berlin,
			wantStart: time.Date(2026, 10, 25, 0, 0, 0, 0, berlin), wantNext: time.Date(2026, 10, 26, 0, 0, 0, 0, berlin),
		},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			t.Parallel()
			start := startOfDay(testCase.now, testCase.zone)
			require.True(t, testCase.wantStart.Equal(start), "start %s, want %s", start, testCase.wantStart)
			next := nextStartOfDay(start, testCase.zone)
			require.True(t, testCase.wantNext.Equal(next), "next %s, want %s", next, testCase.wantNext)
			require.True(t, next.After(testCase.now), "the next day starts after now: a deadline, never a loop")
		})
	}
	require.Equal(t, 23*time.Hour, nextStartOfDay(time.Date(2026, 3, 29, 0, 0, 0, 0, berlin), berlin).Sub(time.Date(2026, 3, 29, 0, 0, 0, 0, berlin)))
	require.Equal(t, 25*time.Hour, nextStartOfDay(time.Date(2026, 10, 25, 0, 0, 0, 0, berlin), berlin).Sub(time.Date(2026, 10, 25, 0, 0, 0, 0, berlin)))
}

func TestFiguresKeepABoundaryAnOlderReadLacks(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	figures := newFiguresState(startOfDay(now, time.UTC), time.UTC)
	queued, granted, cancelled := now.Add(-3*time.Minute), now.Add(-2*time.Minute), now.Add(-time.Minute)
	newer := model.Run{
		ID: uuid.New(), Project: "builder", State: model.RunStateCancelled, CreatedAt: queued, QueuedAt: &queued,
		CancelledAt: &cancelled, Stages: model.Stages{SlotGranted: &granted},
	}
	older := newer
	older.Stages = model.Stages{} // read before its slot was recorded, applied after the newer read
	figures.apply([]model.Run{newer}, now.Add(-queueWaitWindow))
	figures.apply([]model.Run{older}, now.Add(-queueWaitWindow))

	kept := figures.entries[newer.ID]
	require.NotNil(t, kept.slotGranted, "a boundary once known is never unset")
	require.True(t, kept.waitCounted)
	require.Len(t, figures.scopes[""].waits, 1, "the wait counted once, its sample with it")
	require.NotPanics(t, func() { figures.expire(now.Add(2 * queueWaitWindow)) })
	require.Empty(t, figures.scopes[""].waits, "the wait left the hour")
	require.Empty(t, figures.scopes["builder"].waits)
}

func TestFiguresStopSamplingAtCapacityAndSaySo(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	figures := newFiguresState(startOfDay(now, time.UTC), time.UTC)
	full := make(sortedDurations, maximumSamples)
	for index := range full {
		full[index] = time.Duration(index) * time.Millisecond
	}
	figures.scopesOf("")[0].toVerdict = full
	requested := now.Add(-time.Second)
	if requested.Before(figures.day) {
		requested = now
	}
	run := model.Run{ID: uuid.New(), Project: "builder", State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: requested, FinishedAt: &now}

	figures.apply([]model.Run{run}, now.Add(-queueWaitWindow))
	figures.apply([]model.Run{run}, now.Add(-queueWaitWindow)) // a second read of it takes no other run's sample
	require.True(t, figures.truncated, "the figures say their durations leave runs out")
	require.Equal(t, 1, figures.scopes[""].verdicts[model.VerdictGreen], "the counts stay exact")
	require.Len(t, figures.scopes[""].toVerdict, maximumSamples, "no sample past the capacity")
	require.Empty(t, figures.scopes["builder"].toVerdict, "a project's samples are within every project's")
	require.Equal(t, full[0], figures.scopes[""].toVerdict[0], "none of the samples kept was taken away")
}

// fullSamples is a sample set one short of its capacity.
func fullSamples() sortedDurations {
	samples := make(sortedDurations, maximumSamples-1, maximumSamples)
	for index := range samples {
		samples[index] = time.Duration(index+1) * time.Millisecond
	}
	return samples
}

// BenchmarkFiguresInsertAtCapacity puts a sample at the front of a full sample set, the most an
// insert moves, and takes it out again: about 0.05 ms, 0.3 ms with -race.
func BenchmarkFiguresInsertAtCapacity(b *testing.B) {
	samples := fullSamples()
	for b.Loop() {
		samples.add(0, false)
		samples.remove(0)
	}
}

// insertAtCapacityBound is the stated bound of an insert and a removal at capacity, both under
// the figures' lock on the Dispatcher's goroutine (BenchmarkFiguresInsertAtCapacity).
const insertAtCapacityBound = 2 * time.Millisecond

// The test takes the fastest of many trials: the work is fixed, and a busy machine only adds
// time to some trials, never takes any away.
//
//nolint:paralleltest // a timing measurement, alone in its package
func TestFiguresInsertAtCapacityStaysBounded(t *testing.T) {
	samples := fullSamples()
	fastest := time.Duration(math.MaxInt64)
	for range 200 {
		started := time.Now()
		samples.add(0, false)
		samples.remove(0)
		fastest = min(fastest, time.Since(started))
	}
	require.Len(t, samples, maximumSamples-1)
	require.Less(t, fastest, insertAtCapacityBound, "%s per insert and removal at capacity", fastest)
}

func TestFiguresObservedWhileRebuildingKeepTheNewestReadOfARun(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	service := &FiguresService{zone: time.UTC, now: func() time.Time { return now }, state: newFiguresState(startOfDay(now, time.UTC), time.UTC)}
	service.duringRebuild = map[uuid.UUID]model.Run{}
	running := model.Run{ID: uuid.New(), Project: "builder", State: model.RunStateRunning, CreatedAt: now}
	queued := running
	queued.State = model.RunStateQueued
	service.Observe(t.Context(), []model.Run{running})
	service.Observe(t.Context(), []model.Run{queued, queued})
	require.Len(t, service.duringRebuild, 1, "one read per run, however often it was observed")
	require.Equal(t, model.RunStateRunning, service.duringRebuild[running.ID].State, "the newest state, never an older read")
}

func TestABackwardClockAcrossMidnightAsksForARebuild(t *testing.T) {
	t.Parallel()
	afterMidnight := time.Date(2026, 12, 3, 0, 10, 0, 0, time.UTC)
	now := afterMidnight
	service := &FiguresService{zone: time.UTC, now: func() time.Time { return now }, state: newFiguresState(startOfDay(now, time.UTC), time.UTC)}
	service.expire()
	require.False(t, service.rebuildDue)

	now = afterMidnight.Add(-20 * time.Minute) // the clock stepped back into yesterday
	service.expire()
	require.True(t, service.rebuildDue, "yesterday's figures are not kept to restore: a rebuild reads them")
	require.True(t, service.rebuilding, "and the figures say they may lag")
}
