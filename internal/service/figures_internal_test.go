package service

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
	"github.com/govengers/builder/internal/testcost"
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
	require.Equal(t, 1, figures.scopes[""].waits.len(), "the wait counted once, its sample with it")
	require.NotPanics(t, func() { figures.expire(now.Add(2 * queueWaitWindow)) })
	require.Zero(t, figures.scopes[""].waits.len(), "the wait left the hour")
	require.Zero(t, figures.scopes["builder"].waits.len())
}

func TestFiguresStopSamplingAtCapacityAndSaySo(t *testing.T) {
	t.Parallel()
	now := time.Now().UTC()
	figures := newFiguresState(startOfDay(now, time.UTC), time.UTC)
	figures.scopesOf("")[0].toVerdict = fullSamples(maximumSamples)
	requested := now.Add(-time.Second)
	if requested.Before(figures.day) {
		requested = now
	}
	run := model.Run{ID: uuid.New(), Project: "builder", State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: requested, FinishedAt: &now}

	figures.apply([]model.Run{run}, now.Add(-queueWaitWindow))
	figures.apply([]model.Run{run}, now.Add(-queueWaitWindow)) // a second read of it takes no other run's sample
	require.True(t, figures.truncated(now), "the figures say their durations leave runs out")
	require.Equal(t, 1, figures.scopes[""].verdicts[model.VerdictGreen], "the counts stay exact")
	require.Equal(t, maximumSamples, figures.scopes[""].toVerdict.len(), "no sample past the capacity")
	require.Zero(t, figures.scopes["builder"].toVerdict.len(), "a project's samples are within every project's")
	require.Equal(t, time.Millisecond, figures.scopes[""].toVerdict.at(0), "none of the samples kept was taken away")
}

// fullSamples is a sample set of that many samples, 1 ms to count ms.
func fullSamples(count int) sortedDurations {
	var samples sortedDurations
	for index := range count {
		samples.add(time.Duration(index+1)*time.Millisecond, true)
	}
	samples.sort()
	return samples
}

// BenchmarkFiguresInsertAtCapacity puts a sample at the front of a full sample set and takes it
// out again: about 0.1 µs (a sorted slice of the same samples took 50 µs, 0.3 ms with -race).
func BenchmarkFiguresInsertAtCapacity(b *testing.B) {
	samples := fullSamples(maximumSamples - 1)
	for b.Loop() {
		samples.add(0, false)
		samples.remove(0)
	}
}

// An insert and a removal, both under the figures' lock on the Dispatcher's goroutine, cost at
// capacity about what they cost at a hundredth of it, where samples that move with every insert,
// as one sorted slice does, cost up to a hundred times as much (testcost.Fastest).
func TestFiguresInsertAtCapacityStaysBounded(t *testing.T) { //nolint:paralleltest // it measures the process's time
	small, full := fullSamples(maximumSamples/100-1), fullSamples(maximumSamples-1)
	putAndTake := func(samples *sortedDurations) func() {
		return func() {
			for range 20_000 {
				samples.add(0, false)
				samples.remove(0)
			}
		}
	}
	fastestSmall, fastestFull := testcost.Fastest(t, 5, putAndTake(&small), putAndTake(&full))
	require.Equal(t, maximumSamples/100-1, small.len())
	require.Equal(t, maximumSamples-1, full.len())
	t.Logf("at a hundredth of the capacity %v, at capacity %v", fastestSmall, fastestFull)
	require.Less(t, fastestFull, 4*fastestSmall, "a hundred times the samples: an insert moves no more of them")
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

func TestFiguresCountOnlyTheRunsThatEndedWithinToday(t *testing.T) {
	t.Parallel()
	day := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	figures := newFiguresState(day, time.UTC)
	requested := day.Add(time.Hour)
	tomorrow := day.Add(24*time.Hour + 5*time.Minute) // read by a rebuild after the clock went back
	today := day.Add(2 * time.Hour)
	figures.apply([]model.Run{
		{ID: uuid.New(), Project: "builder", State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: requested, FinishedAt: &tomorrow},
		{ID: uuid.New(), Project: "builder", State: model.RunStateFinished, Verdict: model.VerdictRed, CreatedAt: requested, FinishedAt: &today},
	}, day)
	require.Zero(t, figures.scopes[""].verdicts[model.VerdictGreen], "a run that ended tomorrow is not today's")
	require.Equal(t, 1, figures.scopes[""].verdicts[model.VerdictRed])
	require.Equal(t, 1, figures.scopes[""].toVerdict.len())
}

// A part's verdict is its split run's; what the record saved it is its own (B136).
func TestFiguresCountWhatAPartSavedAndNotItsVerdict(t *testing.T) {
	t.Parallel()
	day := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	figures := newFiguresState(day, time.UTC)
	requested, ended := day.Add(time.Hour), day.Add(2*time.Hour)
	parent, source, saved := uuid.New(), uuid.New(), 40
	part := model.Run{
		ID: uuid.New(), Project: "builder", State: model.RunStateFinished, Verdict: model.VerdictGreen, CreatedAt: requested, FinishedAt: &ended,
		ParentRun: &parent, AnsweredFrom: &source, SavedSeconds: &saved,
	}
	figures.apply([]model.Run{part}, day)
	figures.apply([]model.Run{part}, day) // read again: counted once
	require.Zero(t, figures.scopes[""].verdicts[model.VerdictGreen])
	require.Zero(t, figures.scopes[""].toVerdict.len())
	require.Equal(t, 40*time.Second, figures.scopes["builder"].saved)
}

func TestFiguresStayTruncatedWhileAnOmittedWaitIsWithinTheHour(t *testing.T) {
	t.Parallel()
	day := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC)
	now := day.Add(24*time.Hour - 10*time.Minute)
	figures := newFiguresState(day, time.UTC)
	figures.scopesOf("")[0].waits = fullSamples(maximumSamples)
	queued, granted := now.Add(-2*time.Minute), now.Add(-time.Minute)
	figures.apply([]model.Run{{ID: uuid.New(), Project: "builder", State: model.RunStateRunning, CreatedAt: queued, QueuedAt: &queued, Stages: model.Stages{SlotGranted: &granted}}}, now.Add(-queueWaitWindow))
	require.True(t, figures.truncated(now), "a wait left out at capacity")

	figures.startDay(day.Add(24 * time.Hour))
	require.True(t, figures.truncated(now.Add(20*time.Minute)), "midnight keeps the flag: the omitted wait is still within the hour")
	require.False(t, figures.truncated(granted.Add(queueWaitWindow)), "and drops it once that wait left the hour")
	require.False(t, figures.expire(granted.Add(queueWaitWindow-time.Second)))
	require.True(t, figures.expire(granted.Add(queueWaitWindow)), "the omitted wait's leaving is a change to announce")
	require.True(t, figures.waitsOmittedUntil.IsZero())
}

func TestTheLeavingOfAnOmittedWaitIsADeadline(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 3, 22, 0, 0, 0, time.UTC) // the omitted wait leaves before midnight
	service := &FiguresService{zone: time.UTC, now: func() time.Time { return now }, state: newFiguresState(startOfDay(now, time.UTC), time.UTC)}
	service.state.waitsOmittedUntil = now.Add(time.Hour)
	require.Equal(t, now.Add(time.Hour), service.nextDeadline(false), "no wait counted and no change: the deadline still comes")
}

// A read of an earlier state is older, but a run queued again at a higher fence is not (B176).
func TestARunQueuedAgainIsNotAnOlderRead(t *testing.T) {
	t.Parallel()
	require.True(t, olderState(model.RunStateQueued, 1, model.RunStateRunning, 1))
	require.False(t, olderState(model.RunStateQueued, 2, model.RunStateRunning, 1))
	require.False(t, olderState(model.RunStateRunning, 1, model.RunStateQueued, 0))
	require.True(t, olderState(model.RunStateRunning, 1, model.RunStateQueued, 2), "a late read of its first agent")
	require.False(t, olderState(model.RunStateFinished, 0, model.RunStateRunning, 1), "a read without the assignment")
	require.True(t, olderState(model.RunStateQueued, 0, model.RunStateRunning, 1))
}

// A run that moved counts its queue wait once, to its second slot, whatever read comes late, and
// no state twice.
func TestFiguresCountAMovedRunOnce(t *testing.T) {
	t.Parallel()
	now := time.Now()
	queued := now.Add(-10 * time.Minute)
	read := func(state model.RunState, fence int64, slot time.Duration) model.Run {
		run := model.Run{
			ID: uuid.UUID{1}, Project: "builder", State: state, CreatedAt: queued, QueuedAt: &queued,
			Assignment: &model.Assignment{Fence: fence},
		}
		if slot != 0 {
			run.Stages.SlotGranted = new(queued.Add(slot))
		}
		return run
	}
	figures := newFiguresState(startOfDay(now, time.UTC), time.UTC)
	window := now.Add(-time.Hour)
	first := read(model.RunStateRunning, 1, time.Minute)
	for _, run := range []model.Run{first, read(model.RunStateQueued, 2, 0), first} {
		figures.apply([]model.Run{run}, window)
	}
	all := figures.scopes[""]
	require.Equal(t, []int{1, 0}, []int{all.queued, all.running})
	figures.apply([]model.Run{read(model.RunStateRunning, 3, 4*time.Minute)}, window)
	require.Equal(t, []int{0, 1}, []int{all.queued, all.running})
	require.Equal(t, 1, all.waits.len())
	require.Equal(t, 4*time.Minute, queueWait(figures.entries[first.ID]))
}
