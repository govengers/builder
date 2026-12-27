package model_test

import (
	"math"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	"github.com/govengers/builder/internal/model"
)

var (
	shop    = uuid.MustParse("0192f0aa-0000-7000-8000-000000000001")
	bakery  = uuid.MustParse("0192f0aa-0000-7000-8000-000000000002")
	berlin  = mustLocation("Europe/Berlin")
	dayZero = time.Date(2026, 12, 1, 0, 0, 0, 0, berlin)
)

func mustLocation(name string) *time.Location {
	location, err := time.LoadLocation(name)
	if err != nil {
		panic(err)
	}
	return location
}

// day is the start and end of the day n days after dayZero in Berlin.
func day(n int) (time.Time, time.Time) {
	starts := dayZero.AddDate(0, 0, n)
	return starts, starts.AddDate(0, 0, 1)
}

func fact(project uuid.UUID, recipe string, finishedAt time.Time, verdict model.Verdict) model.RollupFact {
	return model.RollupFact{
		RunID: uuid.New(), FinishedAt: finishedAt, ProjectID: project, Project: map[uuid.UUID]string{shop: "shop", bakery: "bakery"}[project],
		Recipe: recipe, Verdict: verdict, VerdictMilliseconds: 1000, Stages: map[model.Stage]int64{model.StageCommand: 800},
	}
}

func scopeOf(t *testing.T, rollups []model.RunRollup, project uuid.UUID) model.RunRollup {
	t.Helper()
	for _, rollup := range rollups {
		if rollup.ProjectID == project {
			return rollup
		}
	}
	t.Fatalf("no rollup of %s", project)
	return model.RunRollup{}
}

func TestADayAddsUpItsRunsPerScope(t *testing.T) {
	t.Parallel()
	starts, ends := day(0)
	replayed := fact(shop, "check", starts.Add(3*time.Hour), model.VerdictGreen)
	replayed.Replayed, replayed.SavedSeconds, replayed.VerdictMilliseconds = true, 90, 50
	slow := fact(bakery, "check", starts.Add(4*time.Hour), model.VerdictErrored)
	slow.VerdictMilliseconds = 9000
	facts := []model.RollupFact{
		fact(shop, "check", starts.Add(time.Hour), model.VerdictGreen), fact(shop, "check", starts.Add(2*time.Hour), model.VerdictRed),
		replayed, slow,
	}
	rollups, _ := model.RollUpDay(starts, ends, ends, facts, nil)
	require.Len(t, rollups, 3, "every project, shop, bakery")

	every := scopeOf(t, rollups, model.EveryProject)
	require.Empty(t, every.Project)
	require.Equal(t, time.Date(starts.Year(), starts.Month(), starts.Day(), 0, 0, 0, 0, time.UTC), every.Day, "the date, at midnight UTC")
	require.Equal(t, []int{4, 2, 1, 1, 1}, []int{every.Runs, every.Green, every.Red, every.Errored, every.Replayed})
	require.Equal(t, int64(90), every.SavedSeconds)
	// 50, 1000, 1000, 9000 by the nearest rank, as Live's figures
	require.Equal(t, int64(1000), *every.TimeToVerdictMedianMs)
	require.Equal(t, int64(9000), *every.TimeToVerdictP90Ms)
	// the replayed run executed nothing: three runs ended the command stage
	require.Equal(t, map[model.Stage]model.StageTotal{model.StageCommand: {Milliseconds: 2400, Runs: 3}}, every.Stages)

	own := scopeOf(t, rollups, shop)
	require.Equal(t, "shop", own.Project)
	require.Equal(t, []int{3, 2, 1, 0, 1}, []int{own.Runs, own.Green, own.Red, own.Errored, own.Replayed})
}

func TestAFixLoopRunsFromTheFirstFailureAfterAGreenToTheNextGreen(t *testing.T) {
	t.Parallel()
	starts, ends := day(0)
	// green, red, errored, green: one loop from the red to the second green; an errored run fails
	// like a red one; the "full" recipe's loop is its own
	facts := []model.RollupFact{
		fact(shop, "check", starts.Add(1*time.Hour), model.VerdictGreen),
		fact(shop, "check", starts.Add(2*time.Hour), model.VerdictRed),
		fact(shop, "check", starts.Add(3*time.Hour), model.VerdictErrored),
		fact(shop, "full", starts.Add(3*time.Hour), model.VerdictRed),
		fact(shop, "check", starts.Add(5*time.Hour), model.VerdictGreen),
	}
	rollups, states := model.RollUpDay(starts, ends, ends, facts, nil)
	own := scopeOf(t, rollups, shop)
	require.Equal(t, 1, own.FixLoops)
	require.Equal(t, int64(3*3600), own.FixLoopSeconds)
	require.Equal(t, int64(3*3600), *own.FixLoopMedianSeconds)
	opened := starts.Add(3 * time.Hour)
	require.Equal(t, []model.LoopState{
		{LoopKey: model.LoopKey{ProjectID: shop, Recipe: "check"}, Project: "shop"},
		{LoopKey: model.LoopKey{ProjectID: shop, Recipe: "full"}, Project: "shop", OpenSince: &opened},
	}, states, "full's loop stays open into the next day")

	// a failure as the recipe's first run opens a loop too; a replayed green ends one
	first := fact(bakery, "check", starts.Add(time.Hour), model.VerdictRed)
	green := fact(bakery, "check", starts.Add(2*time.Hour), model.VerdictGreen)
	green.Replayed = true
	rollups, _ = model.RollUpDay(starts, ends, ends, []model.RollupFact{first, green}, nil)
	require.Equal(t, 1, scopeOf(t, rollups, bakery).FixLoops)
}

func TestALoopCarriesAcrossDaysAndIsAbandonedOnTheDayItPassesTheLimit(t *testing.T) {
	t.Parallel()
	opened := dayZero.Add(10 * time.Hour)
	before := []model.LoopState{{LoopKey: model.LoopKey{ProjectID: shop, Recipe: "check"}, Project: "shop", OpenSince: &opened}}

	// ten days later a green ends it: a fix loop of that day, ten days long
	starts, ends := day(10)
	rollups, states := model.RollUpDay(starts, ends, ends, []model.RollupFact{fact(shop, "check", starts.Add(10*time.Hour), model.VerdictGreen)}, before)
	require.Equal(t, 1, scopeOf(t, rollups, shop).FixLoops)
	require.Equal(t, int64(10*24*3600), scopeOf(t, rollups, shop).FixLoopSeconds)
	require.Nil(t, states[0].OpenSince)

	// fourteen days later, with no run of the recipe that day: abandoned on that day
	starts, ends = day(14)
	rollups, states = model.RollUpDay(starts, ends, ends, nil, before)
	require.Equal(t, 1, scopeOf(t, rollups, shop).AbandonedLoops)
	require.Equal(t, 1, scopeOf(t, rollups, model.EveryProject).AbandonedLoops)
	require.Zero(t, scopeOf(t, rollups, shop).Runs)
	require.Equal(t, &opened, states[0].OpenSince, "still open")

	// the day it passes, a green before the limit ends it as a fix loop, not abandoned
	rollups, _ = model.RollUpDay(starts, ends, ends, []model.RollupFact{fact(shop, "check", starts.Add(9*time.Hour), model.VerdictGreen)}, before)
	require.Equal(t, []int{1, 0}, []int{scopeOf(t, rollups, shop).FixLoops, scopeOf(t, rollups, shop).AbandonedLoops})
	// a green after the limit that day: abandoned, and no fix loop
	rollups, _ = model.RollUpDay(starts, ends, ends, []model.RollupFact{fact(shop, "check", starts.Add(11*time.Hour), model.VerdictGreen)}, before)
	require.Equal(t, []int{0, 1}, []int{scopeOf(t, rollups, shop).FixLoops, scopeOf(t, rollups, shop).AbandonedLoops})

	// later, a green ends it: neither a fix loop nor abandoned again
	starts, ends = day(20)
	rollups, states = model.RollUpDay(starts, ends, ends, []model.RollupFact{fact(shop, "check", starts.Add(time.Hour), model.VerdictGreen)}, before)
	require.Equal(t, []int{0, 0}, []int{scopeOf(t, rollups, shop).FixLoops, scopeOf(t, rollups, shop).AbandonedLoops})
	require.Nil(t, states[0].OpenSince)
}

func TestADayOfTwentyFiveHoursHoldsItsLastHour(t *testing.T) {
	t.Parallel()
	// 25.10.2026 in Berlin: the clocks fall back, the day has 25 hours
	starts := time.Date(2026, 10, 25, 0, 0, 0, 0, berlin)
	ends := starts.AddDate(0, 0, 1)
	require.Equal(t, 25*time.Hour, ends.Sub(starts))
	rollups, _ := model.RollUpDay(starts, ends, ends, []model.RollupFact{fact(shop, "check", starts.Add(24*time.Hour+30*time.Minute), model.VerdictGreen)}, nil)
	require.Equal(t, 1, scopeOf(t, rollups, model.EveryProject).Runs)
}

func TestAGreenExactlyAtTheLimitIsAbandonedNotFixed(t *testing.T) {
	t.Parallel()
	opened := dayZero.Add(10 * time.Hour)
	before := []model.LoopState{{LoopKey: model.LoopKey{ProjectID: shop, Recipe: "check"}, Project: "shop", OpenSince: &opened}}
	starts, ends := day(14)
	atLimit := fact(shop, "check", opened.Add(model.FixLoopLimit), model.VerdictGreen)
	rollups, _ := model.RollUpDay(starts, ends, ends, []model.RollupFact{atLimit}, before)
	require.Equal(t, []int{0, 1}, []int{scopeOf(t, rollups, shop).FixLoops, scopeOf(t, rollups, shop).AbandonedLoops}, "one class, never both")
	justBefore := fact(shop, "check", opened.Add(model.FixLoopLimit-time.Second), model.VerdictGreen)
	rollups, _ = model.RollUpDay(starts, ends, ends, []model.RollupFact{justBefore}, before)
	require.Equal(t, []int{1, 0}, []int{scopeOf(t, rollups, shop).FixLoops, scopeOf(t, rollups, shop).AbandonedLoops})
}

func TestTodayCountsAnAbandonmentOnlyOnceItsInstantPassed(t *testing.T) {
	t.Parallel()
	opened := dayZero.Add(18 * time.Hour)
	before := []model.LoopState{{LoopKey: model.LoopKey{ProjectID: shop, Recipe: "check"}, Project: "shop", OpenSince: &opened}}
	starts, ends := day(14) // the loop passes its limit at 18:00
	rollups, _ := model.RollUpDay(starts, ends, starts.Add(9*time.Hour), nil, before)
	require.Zero(t, scopeOf(t, rollups, model.EveryProject).AbandonedLoops, "at 09:00 it is not abandoned yet")
	rollups, _ = model.RollUpDay(starts, ends, starts.Add(19*time.Hour), nil, before)
	require.Equal(t, 1, scopeOf(t, rollups, shop).AbandonedLoops, "at 19:00 it is")
}

// A part of a split run adds its stages and nothing else (B138).
func TestAPartCountsItsStagesOnly(t *testing.T) {
	t.Parallel()
	starts := time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC)
	project := uuid.New()
	fact := func(verdict model.Verdict, part bool) model.RollupFact {
		return model.RollupFact{
			RunID: uuid.New(), FinishedAt: starts.Add(time.Hour), ProjectID: project, Project: "builder", Recipe: "check", Verdict: verdict,
			Part: part, Stages: map[model.Stage]int64{model.StageCommand: 10},
		}
	}
	// a part answered from the record: what it saved counts, its verdict does not, and it executed nothing
	answered := fact(model.VerdictGreen, true)
	answered.Replayed, answered.SavedSeconds = true, 40
	rollups, states := model.RollUpDay(starts, starts.Add(24*time.Hour), starts.Add(24*time.Hour),
		[]model.RollupFact{fact(model.VerdictGreen, false), fact(model.VerdictRed, true), answered}, nil)
	require.Equal(t, 1, rollups[0].Runs)
	require.Zero(t, rollups[0].Red)
	require.Equal(t, 1, rollups[0].Green)
	require.Equal(t, 1, rollups[0].Replayed)
	require.EqualValues(t, 40, rollups[0].SavedSeconds)
	require.Equal(t, model.StageTotal{Milliseconds: 20, Runs: 2}, rollups[0].Stages[model.StageCommand])
	require.Nil(t, states[0].OpenSince, "a red part opens no fix loop")
}

// The cost of adding up a day grows with its runs, not with their square (B118). A day of 16 000
// runs is measured against eight days of 2000, the same work as long as the cost is linear: about
// as long, where a quadratic step makes the one day up to eight times as long. Only a clock sees
// comparisons that allocate nothing, so it is the process's CPU time, which a busy host does not
// run up; the two are equally long, so what it does slow, it slows alike; and each counts its
// fastest of the rounds taken in turns.
func TestADaysRollUpGrowsWithItsRunsNotTheirSquare(t *testing.T) { //nolint:paralleltest // it measures the process's time
	const small, days = 2000, 8
	starts, ends := day(0)
	factsOf := func(runs int) []model.RollupFact {
		facts := make([]model.RollupFact, 0, runs)
		for index := range runs {
			// two recipes: a step that looks back over a recipe's runs shows as well
			recipe := []string{"check", "release"}[index%2]
			verdict := []model.Verdict{model.VerdictGreen, model.VerdictRed, model.VerdictRed, model.VerdictGreen}[index%4]
			facts = append(facts, fact(shop, recipe, starts.Add(time.Duration(index)*time.Second), verdict))
		}
		return facts
	}
	took := func(facts []model.RollupFact, times int) time.Duration {
		runtime.GC() // what came before is not collected on this one's time
		started := processTime(t)
		for range times {
			rollups, _ := model.RollUpDay(starts, ends, ends, facts, nil)
			require.Equal(t, len(facts), scopeOf(t, rollups, shop).Runs)
		}
		return processTime(t) - started
	}
	apart, together := factsOf(small), factsOf(days*small)
	fastestApart, fastestTogether := time.Duration(math.MaxInt64), time.Duration(math.MaxInt64)
	for range 5 {
		fastestApart, fastestTogether = min(fastestApart, took(apart, days)), min(fastestTogether, took(together, 1))
	}
	t.Logf("eight days of 2000 runs took %v, one of 16 000 took %v", fastestApart, fastestTogether)
	require.Less(t, fastestTogether, 3*fastestApart, "the same runs in one day: far from eight times the work")
}

// processTime is the CPU time the process has used.
func processTime(t *testing.T) time.Duration {
	t.Helper()
	var used syscall.Rusage
	require.NoError(t, syscall.Getrusage(syscall.RUSAGE_SELF, &used))
	return time.Duration(used.Utime.Nano() + used.Stime.Nano())
}
